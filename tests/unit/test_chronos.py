import asyncio
from datetime import UTC, datetime, timedelta

import jwt
import pytest
from aiohttp import web

from mhg.chronos import ArmedJob, ChronosNas, JwtSigner
from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineStatus
from mhg.machines.fake import FakeDriver
from mhg.registry import Registry, State

PORTAL = "http://host.docker.internal:8080"
TOKENS = {"tok-a": "agent-a", "tok-b": "agent-b"}


class RecordingPost:
    def __init__(self, statuses):
        self.statuses = list(statuses)
        self.calls = []

    async def __call__(self, url, bearer, body):
        self.calls.append((url, bearer, body))
        status = self.statuses.pop(0)
        if isinstance(status, Exception):
            raise status
        return status


@pytest.fixture
async def env(aiohttp_client, agent_configs, tmp_path):
    registry = Registry(agent_configs)
    driver = FakeDriver({"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.SUSPENDED})
    lifecycle = Lifecycle(registry, driver, wake_timeout_s=2)
    await lifecycle.sync_from_machines()
    signer = JwtSigner.load_or_create(tmp_path / "jwt.pem")
    post = RecordingPost([202])
    nas = ChronosNas(
        registry, lifecycle, signer, portal_url=PORTAL,
        agent_for_token=lambda t: registry.find(TOKENS.get(t, "")),
        http_post=post, retry_delay_s=0.01, max_attempts=3, wake_timeout_s=2,
    )
    app = web.Application()
    nas.add_routes(app)
    client = await aiohttp_client(app)
    yield registry, driver, nas, post, signer, client
    for agent_id in TOKENS.values():
        for job in nas.armed_for(agent_id):
            if job.task:
                job.task.cancel()


def provision_body(job_id, fire_at):
    return {"job_id": job_id, "fire_at": fire_at.isoformat(),
            "agent_callback_url": "http://127.0.0.1:18641",
            "dedup_key": f"{job_id}:{fire_at.isoformat()}"}


async def test_provision_list_cancel_are_scoped_to_the_calling_agent(env):
    _, _, nas, _, _, client = env
    later = datetime.now(UTC) + timedelta(hours=1)
    auth_a = {"Authorization": "Bearer tok-a"}
    resp = await client.post("/api/agent-cron/provision", json=provision_body("j1", later), headers=auth_a)
    assert resp.status == 200 and (await resp.json())["schedule_id"]
    again = await client.post("/api/agent-cron/provision", json=provision_body("j1", later), headers=auth_a)
    assert again.status == 200 and len(nas.armed_for("agent-a")) == 1  # upsert, no duplicate
    listed = await (await client.get("/api/agent-cron/list", headers=auth_a)).json()
    assert [j["job_id"] for j in listed["armed"]] == ["j1"]
    listed_b = await (await client.get("/api/agent-cron/list", headers={"Authorization": "Bearer tok-b"})).json()
    assert listed_b == {"armed": []}
    assert (await client.post("/api/agent-cron/cancel", json={"job_id": "j1"}, headers=auth_a)).status == 200
    assert (await client.post("/api/agent-cron/cancel", json={"job_id": "j1"}, headers=auth_a)).status == 200
    assert nas.armed_for("agent-a") == []
    assert (await client.get("/api/agent-cron/list", headers={"Authorization": "Bearer nope"})).status == 401


async def test_due_job_wakes_only_its_agent_and_fires_with_valid_jwt(env):
    registry, driver, nas, post, _, client = env
    soon = datetime.now(UTC) + timedelta(milliseconds=100)
    await client.post("/api/agent-cron/provision", json=provision_body("j1", soon),
                      headers={"Authorization": "Bearer tok-a"})
    agent = registry.get("agent-a")
    for _ in range(50):
        if driver.calls:
            break
        await asyncio.sleep(0.05)
    assert driver.calls == [("resume", "agent-a")]
    registry.set_state(agent, State.RUNNING, "relay connected")  # what the relay does on hello
    for _ in range(50):
        if post.calls:
            break
        await asyncio.sleep(0.05)
    url, bearer, body = post.calls[0]
    assert url == "http://127.0.0.1:18641/api/cron/fire" and body["job_id"] == "j1"
    jwks = await (await client.get("/.well-known/jwks.json")).json()
    key = jwt.PyJWK(jwks["keys"][0]).key
    claims = jwt.decode(bearer, key, algorithms=["RS256"], audience="agent:agent-a", issuer=PORTAL)
    assert claims["purpose"] == "cron_fire"
    assert registry.get("agent-b").state == State.SUSPENDED
    await asyncio.sleep(0.05)
    assert nas.armed_for("agent-a") == []


async def test_fire_retries_on_503_and_transport_errors(env):
    registry, _, nas, post, _, _ = env
    agent = registry.get("agent-a")
    registry.set_state(agent, State.RUNNING, "test")
    post.statuses = [503, OSError("refused"), 202]
    await nas.fire(ArmedJob("agent-a", "j9", datetime.now(UTC), "s1", "http://127.0.0.1:18641"))
    assert len(post.calls) == 3
    assert registry.events[-1].kind == "cron.fired"


async def test_fire_stops_on_401(env):
    registry, _, nas, post, _, _ = env
    registry.set_state(registry.get("agent-a"), State.RUNNING, "test")
    post.statuses = [401]
    await nas.fire(ArmedJob("agent-a", "j9", datetime.now(UTC), "s1", "http://127.0.0.1:18641"))
    assert len(post.calls) == 1 and registry.events[-1].kind == "error"
