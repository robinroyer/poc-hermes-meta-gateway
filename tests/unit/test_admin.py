import asyncio
from datetime import UTC, datetime

from aiohttp import web

from mhg.admin import add_admin_routes
from mhg.chronos import ArmedJob
from mhg.hermes_jobs import CronMeta
from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineStatus
from mhg.machines.fake import FakeDriver
from mhg.registry import Registry
from mhg.relay import RelayHub
from mhg.transcripts import Transcripts

JSON = {"Content-Type": "application/json"}


async def test_admin_state_and_wake(aiohttp_client, agent_configs):
    registry = Registry(agent_configs)
    driver = FakeDriver({"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.RUNNING})
    lifecycle = Lifecycle(registry, driver, wake_timeout_s=5)
    await lifecycle.sync_from_machines()
    relay = RelayHub(registry, lifecycle, Transcripts(), secret_for=lambda _: None)
    fire_at = datetime(2026, 11, 24, 18, 0, tzinfo=UTC)
    job = ArmedJob("agent-a", "j1", fire_at, "s1", "http://127.0.0.1:18641",
                   meta=CronMeta("j1", "Daily", "0 9 * * *", "say hi", "telegram:alice"),
                   last_fire_at="2026-11-23T18:00:00+00:00", last_status="accepted 202")
    app = web.Application()
    add_admin_routes(app, registry, lifecycle, relay, driver, lambda: [job])
    client = await aiohttp_client(app)

    state = await (await client.get("/api/admin/state")).json()
    row = state["agents"][0]
    assert row["id"] == "agent-a" and row["state"] == "suspended" and row["machine"] == "suspended"
    assert "armed" not in row
    assert state["crons"] == [{
        "agent_id": "agent-a", "owner": "alice", "bot_id": "bot-a", "job_id": "j1",
        "name": "Daily", "schedule": "0 9 * * *", "prompt": "say hi", "deliver": "telegram:alice",
        "fire_at": fire_at.isoformat(), "last_fire_at": "2026-11-23T18:00:00+00:00",
        "last_status": "accepted 202"}]
    assert row["connected"] is False and row["buffered"] == 0
    assert state["events"][0]["kind"] == "state"

    # Wake endpoint triggers resume
    assert (await client.post("/api/admin/agents/agent-a/wake")).status == 415
    assert driver.calls == []
    assert (await client.post("/api/admin/agents/agent-a/wake", headers=JSON)).status == 202
    await asyncio.sleep(0.05)  # let the wake task run
    assert ("resume", "agent-a") in driver.calls

    # Log a second event and verify events are newest-first
    registry.log("agent-a", "test", "second event")
    state = await (await client.get("/api/admin/state")).json()
    assert state["events"][0]["kind"] == "test"
    # Verify there's at least one more event and wake is in the list
    assert any(e["kind"] == "wake" for e in state["events"])

    assert (await client.post("/api/admin/agents/nobody/wake", headers=JSON)).status == 404
    assert (await client.get("/admin")).status == 200
