import json
from datetime import UTC, datetime, timedelta

import aiohttp
import pytest
from aiohttp import web

from mhg.channel_crons import ChannelCrons
from mhg.chronos import ChronosNas, JwtSigner
from mhg.hermes_jobs import CronMeta, HermesJobsError
from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineStatus
from mhg.machines.fake import FakeDriver
from mhg.registry import Registry, State
from tests.unit.conftest import as_user, signed_in_as
from tests.unit.test_chronos import AUTH_A, PORTAL, TOKENS, RecordingPost, provision_body

JSON = {"Content-Type": "application/json"}
JOB_ID = "abc123def456"
META = CronMeta(JOB_ID, "Daily", "every 3m", "say hi", "telegram:alice")
CREATE = {"bot_id": "bot-a", "name": "Daily", "schedule": "every 3m",
          "prompt": "say hi"}


class FakeJobs:
    def __init__(self):
        self.created, self.deleted = [], []
        self.create_error: Exception | None = None
        self.delete_result = True

    async def create(self, agent, *, name, schedule, prompt, deliver):
        self.created.append((agent.id, name, schedule, prompt, deliver))
        if self.create_error:
            raise self.create_error
        return META

    async def get(self, agent, job_id):
        return None

    async def delete(self, agent, job_id):
        self.deleted.append((agent.id, job_id))
        return self.delete_result


class ResumingDriver(FakeDriver):
    """A resume ends with the agent's relay handshake, as in production."""

    def __init__(self, registry, statuses):
        super().__init__(statuses)
        self._registry = registry

    async def resume(self, agent_id: str) -> None:
        await super().resume(agent_id)
        self._registry.set_state(self._registry.get(agent_id), State.RUNNING, "test handshake")


@pytest.fixture
async def env(aiohttp_client, agent_configs, tmp_path):
    registry = Registry(agent_configs)
    driver = ResumingDriver(registry, {"agent-a": MachineStatus.SUSPENDED,
                                       "agent-b": MachineStatus.SUSPENDED})
    lifecycle = Lifecycle(registry, driver, wake_timeout_s=0.3)
    await lifecycle.sync_from_machines()
    jobs = FakeJobs()
    nas = ChronosNas(
        registry, lifecycle, JwtSigner.load_or_create(tmp_path / "jwt.pem"), portal_url=PORTAL,
        agent_for_token=lambda t: registry.find(TOKENS.get(t, "")),
        http_post=RecordingPost([202]), jobs=None, store_path=tmp_path / "chronos.json",
    )
    app = web.Application(middlewares=[signed_in_as("alice")])
    nas.add_routes(app)
    ChannelCrons(registry, lifecycle, nas, jobs).add_routes(app)
    client = await aiohttp_client(app)
    yield registry, driver, nas, jobs, client
    for job in nas.all_jobs():
        job.task.cancel()


async def arm(client, job_id=JOB_ID):
    fire_at = datetime.now(UTC) + timedelta(hours=1)
    response = await client.post("/api/agent-cron/provision", headers=AUTH_A,
                                 json=provision_body(job_id, fire_at))
    assert response.status == 200


def events(registry, kind):
    return [e.detail for e in registry.events if e.kind == kind]


def list_url(bot="bot-a"):
    return f"/api/channel/crons?bot_id={bot}"


def delete_url(job_id=JOB_ID, bot="bot-a"):
    return f"/api/channel/crons/{job_id}?bot_id={bot}"


async def test_list_returns_the_catalogue_without_waking_the_agent(env):
    registry, driver, nas, _, client = env
    await arm(client)
    nas.remember_meta("agent-a", META)
    response = await client.get(list_url())
    [cron] = (await response.json())["crons"]
    armed = nas.armed_for("agent-a")[0]
    assert response.status == 200
    assert cron == {"job_id": JOB_ID, "name": "Daily", "schedule": "every 3m", "prompt": "say hi",
                    "deliver": "telegram:alice", "fire_at": armed.fire_at_text,
                    "last_fire_at": None, "last_status": None}
    assert driver.calls == [] and registry.get("agent-a").state == State.SUSPENDED


async def test_list_shows_nulls_for_unknown_metadata(env):
    _, _, _, _, client = env
    await arm(client)
    [cron] = (await (await client.get(list_url())).json())["crons"]
    assert (cron["name"], cron["schedule"], cron["prompt"], cron["deliver"]) == (None,) * 4


async def test_list_is_not_logged(env):
    registry, _, _, _, client = env
    await client.get(list_url())
    assert [e for e in registry.events if e.kind.startswith(("channel", "cron"))] == []


async def test_list_only_shows_the_agents_own_crons(env):
    _, _, _, _, client = env
    await arm(client)
    assert (await (await client.get(list_url("bot-b"), headers=as_user("bob"))).json()) == {"crons": []}


async def test_list_by_a_non_owner_is_refused_and_logged_without_waking(env):
    registry, driver, _, _, client = env
    response = await client.get(list_url(), headers=as_user("bob"))
    assert response.status == 403
    assert (await response.json())["error"] == "bob n'est pas autorisé à gérer les crons de bot-a"
    assert events(registry, "channel.rejected") == ["bob is not the owner of bot-a (cron.list)"]
    assert driver.calls == []


async def test_list_needs_a_known_bot(env):
    _, _, _, _, client = env
    assert (await client.get("/api/channel/crons")).status == 400
    assert (await client.get(list_url("bot-z"))).status == 404


async def test_add_wakes_the_agent_creates_the_job_and_remembers_its_meta(env):
    registry, driver, nas, jobs, client = env
    await arm(client)
    response = await client.post("/api/channel/crons", json=CREATE)
    body = await response.json()
    assert response.status == 201
    assert driver.calls == [("resume", "agent-a")]
    assert jobs.created == [("agent-a", "Daily", "every 3m", "say hi", "telegram:alice")]
    assert nas.armed_for("agent-a")[0].meta == META
    assert body["cron"]["job_id"] == JOB_ID and body["cron"]["name"] == "Daily"
    assert events(registry, "channel.cron.add") == ["alice added Daily (every 3m) → abc123def456"]


async def test_add_answers_even_when_hermes_has_not_armed_the_job_yet(env):
    *_, client = env
    response = await client.post("/api/channel/crons", json=CREATE)
    assert response.status == 201
    assert (await response.json())["cron"] == {
        "job_id": JOB_ID, "name": "Daily", "schedule": "every 3m", "prompt": "say hi",
        "deliver": "telegram:alice", "fire_at": None, "last_fire_at": None, "last_status": None}


async def test_add_by_a_non_owner_is_refused_without_waking(env):
    registry, driver, _, jobs, client = env
    response = await client.post("/api/channel/crons", json=CREATE, headers=as_user("bob"))
    assert response.status == 403
    assert events(registry, "channel.rejected") == ["bob is not the owner of bot-a (cron.add)"]
    assert driver.calls == [] and jobs.created == []


@pytest.mark.parametrize("patch", [
    {"name": ""}, {"schedule": 3}, {"prompt": None}, {"bot_id": ["bot-a"]}, {"bot_id": ""},
])
async def test_add_needs_non_empty_strings(env, patch):
    _, driver, _, jobs, client = env
    response = await client.post("/api/channel/crons", json={**CREATE, **patch})
    assert response.status == 400
    assert driver.calls == [] and jobs.created == []


async def test_add_reports_missing_fields_and_bad_bodies(env):
    _, _, _, _, client = env
    assert (await client.post("/api/channel/crons", json={"bot_id": "bot-a"})).status == 400
    assert (await client.post("/api/channel/crons", json=[])).status == 400
    assert (await client.post("/api/channel/crons", data=b"nope", headers=JSON)).status == 400
    assert (await client.post("/api/channel/crons", json={**CREATE, "bot_id": "bot-z"})).status == 404


async def test_add_without_json_content_type_is_refused(env):
    _, driver, _, jobs, client = env
    response = await client.post("/api/channel/crons", data=json.dumps(CREATE),
                                 headers={"Content-Type": "text/plain"})
    assert response.status == 415
    assert driver.calls == [] and jobs.created == []


@pytest.mark.parametrize("status", [400, 404, 409, 422])
async def test_add_relays_a_hermes_rejection_as_400(env, status):
    registry, _, _, jobs, client = env
    jobs.create_error = HermesJobsError(status, "Invalid schedule 'soon'")
    response = await client.post("/api/channel/crons", json=CREATE)
    assert response.status == 400
    assert (await response.json())["error"] == "Invalid schedule 'soon'"
    assert events(registry, "channel.cron.add") == []
    assert "Invalid schedule" in events(registry, "error")[0]


@pytest.mark.parametrize("error", [HermesJobsError(500, "boom"), HermesJobsError(401, "bad key"),
                                   HermesJobsError(403, "forbidden"), aiohttp.ClientConnectionError(),
                                   TimeoutError()])
async def test_add_maps_hermes_failures_and_auth_refusals_to_502(env, error):
    registry, _, _, jobs, client = env
    jobs.create_error = error
    assert (await client.post("/api/channel/crons", json=CREATE)).status == 502
    assert len(events(registry, "error")) == 1


async def test_add_times_out_with_504_when_the_agent_never_runs(env):
    registry, driver, _, jobs, client = env

    async def resume_without_handshake(agent_id):
        driver.calls.append(("resume", agent_id))

    driver.resume = resume_without_handshake
    response = await client.post("/api/channel/crons", json=CREATE)
    assert response.status == 504
    assert jobs.created == []
    assert "not running" in events(registry, "error")[0]


async def test_add_is_unavailable_without_a_jobs_client(aiohttp_client, agent_configs, tmp_path):
    registry = Registry(agent_configs)
    driver = FakeDriver({"agent-a": MachineStatus.SUSPENDED})
    lifecycle = Lifecycle(registry, driver)
    nas = ChronosNas(registry, lifecycle, JwtSigner.load_or_create(tmp_path / "jwt.pem"),
                     portal_url=PORTAL, agent_for_token=lambda _: None, http_post=RecordingPost([]))
    app = web.Application(middlewares=[signed_in_as("alice")])
    ChannelCrons(registry, lifecycle, nas, None).add_routes(app)
    client = await aiohttp_client(app)
    assert (await client.post("/api/channel/crons", json=CREATE)).status == 503
    assert (await client.delete(delete_url(), headers=JSON)).status == 503
    assert driver.calls == []


async def test_delete_removes_the_job_from_hermes_and_the_catalogue(env):
    registry, driver, nas, jobs, client = env
    await arm(client)
    response = await client.delete(delete_url(), headers=JSON)
    assert response.status == 200
    assert driver.calls == [("resume", "agent-a")]
    assert jobs.deleted == [("agent-a", JOB_ID)]
    assert nas.armed_for("agent-a") == []
    assert events(registry, "channel.cron.delete") == ["alice deleted abc123def456"]


async def test_delete_succeeds_when_hermes_no_longer_knows_the_job(env):
    _, _, nas, jobs, client = env
    await arm(client)
    jobs.delete_result = False
    assert (await client.delete(delete_url(), headers=JSON)).status == 200
    assert nas.armed_for("agent-a") == []


@pytest.mark.parametrize("job_id", ["short", "ABC123DEF456", "abc123def45g", "abc123def4567", "..%2Fx"])
async def test_delete_rejects_malformed_job_ids(env, job_id):
    _, driver, _, jobs, client = env
    assert (await client.delete(delete_url(job_id), headers=JSON)).status == 400
    assert driver.calls == [] and jobs.deleted == []


async def test_delete_of_a_job_outside_the_catalogue_is_404_without_waking(env):
    _, driver, _, jobs, client = env
    assert (await client.delete(delete_url(), headers=JSON)).status == 404
    assert driver.calls == [] and jobs.deleted == []


async def test_delete_cannot_reach_another_agents_job(env):
    _, driver, nas, jobs, client = env
    await arm(client)  # armed on agent-a
    assert (await client.delete(delete_url(bot="bot-b"), headers={**JSON, **as_user("bob")})).status == 404
    assert len(nas.armed_for("agent-a")) == 1 and jobs.deleted == [] and driver.calls == []


async def test_delete_by_a_non_owner_is_refused_without_waking(env):
    registry, driver, nas, jobs, client = env
    await arm(client)
    assert (await client.delete(delete_url(), headers={**JSON, **as_user("bob")})).status == 403
    assert events(registry, "channel.rejected") == ["bob is not the owner of bot-a (cron.delete)"]
    assert len(nas.armed_for("agent-a")) == 1 and jobs.deleted == [] and driver.calls == []


async def test_delete_without_json_content_type_is_refused(env):
    _, _, nas, jobs, client = env
    await arm(client)
    assert (await client.delete(delete_url())).status == 415
    assert jobs.deleted == [] and len(nas.armed_for("agent-a")) == 1


async def test_delete_maps_a_hermes_failure_and_keeps_the_catalogue(env):
    registry, _, nas, jobs, client = env
    await arm(client)

    async def refuse(agent, job_id):
        raise HermesJobsError(500, "boom")

    jobs.delete = refuse
    assert (await client.delete(delete_url(), headers=JSON)).status == 502
    assert len(nas.armed_for("agent-a")) == 1
    assert events(registry, "channel.cron.delete") == [] and len(events(registry, "error")) == 1
