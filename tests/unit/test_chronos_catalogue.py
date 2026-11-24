import asyncio
import json
from datetime import UTC, datetime, timedelta

import pytest
from aiohttp import web

from mhg.chronos import ChronosNas, JwtSigner
from mhg.hermes_jobs import CronMeta
from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineStatus
from mhg.machines.fake import FakeDriver
from mhg.registry import Registry, State
from tests.unit.test_chronos import (
    AUTH_A,
    PORTAL,
    TOKENS,
    RecordingPost,
    provision_body,
    wait_until,
)

META = CronMeta("j1", "Daily", "0 9 * * *", "say hi", "origin")
HOUR = timedelta(hours=1)


class FakeJobs:
    def __init__(self, meta=META, error: Exception | None = None):
        self.meta, self.error, self.calls = meta, error, []

    async def get(self, agent, job_id):
        self.calls.append((agent.id, job_id))
        if self.error:
            raise self.error
        return self.meta


class Harness:
    def __init__(self, registry, lifecycle, signer, post, aiohttp_client, tmp_path):
        self.registry, self.lifecycle, self.signer, self.post = registry, lifecycle, signer, post
        self._aiohttp_client = aiohttp_client
        self.store_path = tmp_path / "chronos.json"
        self.nases: list[ChronosNas] = []

    def new_nas(self, **options) -> ChronosNas:
        nas = ChronosNas(
            self.registry, self.lifecycle, self.signer, portal_url=PORTAL,
            agent_for_token=lambda t: self.registry.find(TOKENS.get(t, "")),
            http_post=self.post, retry_delay_s=0.01, max_attempts=3, wake_timeout_s=2, **options,
        )
        self.nases.append(nas)
        return nas

    async def client_for(self, nas):
        app = web.Application()
        nas.add_routes(app)
        return await self._aiohttp_client(app)


@pytest.fixture
async def harness(aiohttp_client, agent_configs, tmp_path):
    registry = Registry(agent_configs)
    driver = FakeDriver({"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.SUSPENDED})
    lifecycle = Lifecycle(registry, driver, wake_timeout_s=2)
    await lifecycle.sync_from_machines()
    signer = JwtSigner.load_or_create(tmp_path / "jwt.pem")
    built = Harness(registry, lifecycle, signer, RecordingPost([202]), aiohttp_client, tmp_path)
    yield built
    for nas in built.nases:
        for agent_id in TOKENS.values():
            for job in nas.armed_for(agent_id):
                if job.task:
                    job.task.cancel()


async def provision(client, job_id, fire_at, headers=AUTH_A):
    response = await client.post("/api/agent-cron/provision", json=provision_body(job_id, fire_at),
                                 headers=headers)
    assert response.status == 200


async def test_reprovision_carries_meta_and_last_status_over(harness):
    nas = harness.new_nas()
    client = await harness.client_for(nas)
    later = datetime.now(UTC) + HOUR
    await provision(client, "j1", later)
    nas.remember_meta("agent-a", META)
    job = nas.armed_for("agent-a")[0]
    job.last_fire_at, job.last_status = "2026-01-01T09:00:00Z", "accepted 202"
    await provision(client, "j1", later + HOUR)
    renewed = nas.armed_for("agent-a")[0]
    assert (renewed.meta, renewed.last_fire_at, renewed.last_status) == (
        META, "2026-01-01T09:00:00Z", "accepted 202")


async def test_all_jobs_lists_every_agent_sorted_by_agent_then_fire_time(harness):
    nas = harness.new_nas()
    client = await harness.client_for(nas)
    now = datetime.now(UTC)
    await provision(client, "late", now + 2 * HOUR)
    await provision(client, "early", now + HOUR)
    await provision(client, "other", now + HOUR, headers={"Authorization": "Bearer tok-b"})
    assert [(j.agent_id, j.job_id) for j in nas.all_jobs()] == [
        ("agent-a", "early"), ("agent-a", "late"), ("agent-b", "other")]


async def test_fire_result_is_recorded_on_the_job_when_hermes_does_not_rearm(harness):
    harness.registry.set_state(harness.registry.get("agent-a"), State.RUNNING, "test")
    nas = harness.new_nas(store_path=harness.store_path)
    client = await harness.client_for(nas)
    fire_at = datetime.now(UTC) + timedelta(milliseconds=50)
    await provision(client, "j1", fire_at)
    await wait_until(lambda: nas.armed_for("agent-a") == [])
    await provision(client, "j1", fire_at + HOUR)
    renewed = nas.armed_for("agent-a")[0]
    assert (renewed.last_fire_at, renewed.last_status) == (fire_at.isoformat(), "accepted 202")


async def test_fire_result_reaches_the_arm_hermes_already_provisioned(harness):
    harness.registry.set_state(harness.registry.get("agent-a"), State.RUNNING, "test")
    harness.post.gate = asyncio.Event()
    nas = harness.new_nas()
    client = await harness.client_for(nas)
    fire_at = datetime.now(UTC) + timedelta(milliseconds=50)
    await provision(client, "j1", fire_at)
    await wait_until(lambda: harness.post.calls)
    await provision(client, "j1", fire_at + HOUR)  # Hermes re-arms before our fire returns
    harness.post.gate.set()
    await wait_until(lambda: nas.armed_for("agent-a")[0].last_status)
    renewed = nas.armed_for("agent-a")[0]
    assert (renewed.last_fire_at, renewed.last_status) == (fire_at.isoformat(), "accepted 202")


@pytest.mark.parametrize(("statuses", "expected"), [
    ([200], "accepted 200"), ([404], "refused 404"), ([503, 503, 503], "gave up"),
    ([ValueError("boom")], "failed"),
])
async def test_last_status_reflects_how_the_fire_ended(harness, statuses, expected):
    harness.registry.set_state(harness.registry.get("agent-a"), State.RUNNING, "test")
    harness.post.statuses = statuses
    nas = harness.new_nas()
    client = await harness.client_for(nas)
    await provision(client, "j1", datetime.now(UTC) + timedelta(milliseconds=30))
    await wait_until(lambda: nas.armed_for("agent-a") == [])
    await provision(client, "j1", datetime.now(UTC) + HOUR)
    assert nas.armed_for("agent-a")[0].last_status == expected


async def test_remember_meta_before_provision_is_applied_at_provision(harness):
    nas = harness.new_nas()
    client = await harness.client_for(nas)
    nas.remember_meta("agent-a", META)
    await provision(client, "j1", datetime.now(UTC) + HOUR)
    assert nas.armed_for("agent-a")[0].meta == META


async def test_remember_meta_after_provision_updates_the_armed_job(harness):
    nas = harness.new_nas()
    client = await harness.client_for(nas)
    await provision(client, "j1", datetime.now(UTC) + HOUR)
    nas.remember_meta("agent-a", META)
    assert nas.armed_for("agent-a")[0].meta == META


async def test_forget_drops_the_arm_its_timer_and_pending_meta(harness):
    nas = harness.new_nas()
    client = await harness.client_for(nas)
    await provision(client, "j1", datetime.now(UTC) + HOUR)
    task = nas.armed_for("agent-a")[0].task
    nas.remember_meta("agent-a", CronMeta("j2", "n", "s", "p", "d"))
    nas.forget("agent-a", "j1")
    nas.forget("agent-a", "j2")
    await asyncio.sleep(0)
    assert nas.armed_for("agent-a") == [] and task.cancelled()
    await provision(client, "j2", datetime.now(UTC) + HOUR)
    assert nas.armed_for("agent-a")[0].meta is None
    assert [e.kind for e in harness.registry.events].count("cron.forget") == 2


async def test_hermes_cancel_also_forgets_the_job_metadata(harness):
    nas = harness.new_nas()
    client = await harness.client_for(nas)
    nas.remember_meta("agent-a", META)
    await client.post("/api/agent-cron/cancel", json={"job_id": "j1"}, headers=AUTH_A)
    await provision(client, "j1", datetime.now(UTC) + HOUR)
    assert nas.armed_for("agent-a")[0].meta is None


async def test_provision_enriches_a_job_without_meta_from_hermes(harness):
    jobs = FakeJobs()
    nas = harness.new_nas(jobs=jobs)
    client = await harness.client_for(nas)
    await provision(client, "j1", datetime.now(UTC) + HOUR)
    await wait_until(lambda: nas.armed_for("agent-a")[0].meta)
    assert nas.armed_for("agent-a")[0].meta == META and jobs.calls == [("agent-a", "j1")]
    assert "cron.meta" in [e.kind for e in harness.registry.events]


async def test_provision_does_not_enrich_a_job_that_already_has_meta(harness):
    jobs = FakeJobs()
    nas = harness.new_nas(jobs=jobs)
    client = await harness.client_for(nas)
    nas.remember_meta("agent-a", META)
    await provision(client, "j1", datetime.now(UTC) + HOUR)
    await provision(client, "j1", datetime.now(UTC) + 2 * HOUR)
    await asyncio.sleep(0.05)
    assert jobs.calls == []


async def test_enrichment_failure_is_logged_and_provision_still_succeeds(harness):
    nas = harness.new_nas(jobs=FakeJobs(error=OSError("agent unreachable")))
    client = await harness.client_for(nas)
    await provision(client, "j1", datetime.now(UTC) + HOUR)
    await wait_until(lambda: any(e.kind == "error" for e in harness.registry.events))
    assert "agent unreachable" in harness.registry.events[-1].detail
    assert nas.armed_for("agent-a")[0].meta is None


async def test_enrichment_of_an_unknown_job_is_logged_as_error(harness):
    nas = harness.new_nas(jobs=FakeJobs(meta=None))
    client = await harness.client_for(nas)
    await provision(client, "j1", datetime.now(UTC) + HOUR)
    await wait_until(lambda: any(e.kind == "error" for e in harness.registry.events))
    assert nas.armed_for("agent-a")[0].meta is None


async def test_provision_writes_the_catalogue_to_disk(harness):
    nas = harness.new_nas(store_path=harness.store_path)
    client = await harness.client_for(nas)
    nas.remember_meta("agent-a", META)
    fire_at = datetime.now(UTC) + HOUR
    await provision(client, "j1", fire_at)
    saved = json.loads(harness.store_path.read_text())
    assert saved == [{
        "agent_id": "agent-a", "job_id": "j1", "fire_at_text": fire_at.isoformat(),
        "schedule_id": nas.armed_for("agent-a")[0].schedule_id,
        "callback_url": "http://127.0.0.1:18641",
        "meta": {"job_id": "j1", "name": "Daily", "schedule": "0 9 * * *", "prompt": "say hi",
                 "deliver": "origin"},
        "last_fire_at": None, "last_status": None,
    }]
    assert not list(harness.store_path.parent.glob("*.tmp"))


async def test_cancel_removes_the_job_from_the_file(harness):
    nas = harness.new_nas(store_path=harness.store_path)
    client = await harness.client_for(nas)
    await provision(client, "j1", datetime.now(UTC) + HOUR)
    await client.post("/api/agent-cron/cancel", json={"job_id": "j1"}, headers=AUTH_A)
    assert json.loads(harness.store_path.read_text()) == []


async def test_restore_rearms_persisted_jobs_with_their_metadata(harness):
    first = harness.new_nas(store_path=harness.store_path)
    client = await harness.client_for(first)
    first.remember_meta("agent-a", META)
    fire_at = datetime.now(UTC) + HOUR
    await provision(client, "j1", fire_at)
    saved = first.armed_for("agent-a")[0]
    saved.last_fire_at, saved.last_status = "yesterday", "accepted 202"
    first.remember_meta("agent-a", META)  # any change persists the catalogue again

    second = harness.new_nas(store_path=harness.store_path)
    second.restore()
    restored = second.armed_for("agent-a")[0]
    assert (restored.job_id, restored.fire_at_text, restored.schedule_id, restored.meta) == (
        "j1", fire_at.isoformat(), saved.schedule_id, META)
    assert (restored.last_fire_at, restored.last_status) == ("yesterday", "accepted 202")
    assert restored.task is not None and not restored.task.done()


def write_store(path, *, agent_id="agent-a", fire_at: datetime):
    path.write_text(json.dumps([{
        "agent_id": agent_id, "job_id": "j1", "fire_at_text": fire_at.isoformat(),
        "schedule_id": "s1", "callback_url": "http://127.0.0.1:18641", "meta": None,
        "last_fire_at": None, "last_status": None}]))


async def test_restore_fires_a_past_due_job_immediately(harness):
    harness.registry.set_state(harness.registry.get("agent-a"), State.RUNNING, "test")
    write_store(harness.store_path, fire_at=datetime.now(UTC) - HOUR)
    nas = harness.new_nas(store_path=harness.store_path)
    nas.restore()
    await wait_until(lambda: harness.post.calls)
    assert harness.post.calls[0][2]["job_id"] == "j1"


async def test_restore_skips_unknown_agents_with_a_warning(harness, caplog):
    write_store(harness.store_path, agent_id="ghost", fire_at=datetime.now(UTC) + HOUR)
    nas = harness.new_nas(store_path=harness.store_path)
    nas.restore()
    assert nas.all_jobs() == [] and "ghost" in caplog.text


async def test_restore_without_a_file_is_a_noop(harness):
    nas = harness.new_nas(store_path=harness.store_path)
    nas.restore()
    assert nas.all_jobs() == []


async def test_cancelled_fire_keeps_the_job_in_the_catalogue_for_the_next_restore(harness):
    harness.registry.set_state(harness.registry.get("agent-a"), State.RUNNING, "test")
    harness.post.gate = asyncio.Event()  # the fire waits for the agent's answer
    nas = harness.new_nas(store_path=harness.store_path)
    client = await harness.client_for(nas)
    await provision(client, "j1", datetime.now(UTC) + timedelta(milliseconds=30))
    await wait_until(lambda: harness.post.calls)
    job = nas.armed_for("agent-a")[0]
    job.task.cancel()  # what asyncio.run does to every task on Ctrl-C
    await asyncio.gather(job.task, return_exceptions=True)
    assert [j.job_id for j in nas.armed_for("agent-a")] == ["j1"]
    assert [row["job_id"] for row in json.loads(harness.store_path.read_text())] == ["j1"]


async def test_catalogue_file_is_private_to_the_owner(harness):
    nas = harness.new_nas(store_path=harness.store_path)
    client = await harness.client_for(nas)
    await provision(client, "j1", datetime.now(UTC) + HOUR)
    assert harness.store_path.stat().st_mode & 0o777 == 0o600


async def test_restore_leaves_a_job_that_is_already_armed_alone(harness):
    nas = harness.new_nas(store_path=harness.store_path)
    client = await harness.client_for(nas)
    await provision(client, "j1", datetime.now(UTC) + HOUR)
    armed = nas.armed_for("agent-a")[0]
    nas.restore()
    assert nas.armed_for("agent-a") == [armed] and not armed.task.cancelled()
    assert "cron.restore" not in [e.kind for e in harness.registry.events]
