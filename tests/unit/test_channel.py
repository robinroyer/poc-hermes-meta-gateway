import asyncio

import pytest
from aiohttp import web

from mhg.channel import ChannelService
from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineStatus
from mhg.machines.fake import FakeDriver
from mhg.registry import Registry, State
from mhg.relay import RelayHub
from mhg.transcripts import Transcripts
from tests.unit.conftest import as_user, signed_in_as


@pytest.fixture
async def env(aiohttp_client, agent_configs):
    registry = Registry(agent_configs)
    driver = FakeDriver({"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.SUSPENDED})
    lifecycle = Lifecycle(registry, driver, wake_timeout_s=5)
    await lifecycle.sync_from_machines()
    transcripts = Transcripts()
    relay = RelayHub(registry, lifecycle, transcripts, secret_for=lambda _: None)
    channel = ChannelService(registry, relay, transcripts)
    app = web.Application(middlewares=[signed_in_as("alice")])
    channel.add_routes(app)
    return registry, driver, await aiohttp_client(app)


async def test_owner_message_is_buffered_and_wakes_only_its_agent(env):
    registry, driver, client = env
    resp = await client.post("/api/channel/messages", json={"bot_id": "bot-a", "text": "salut"})
    assert resp.status == 202
    await asyncio.sleep(0.05)  # let the wake task run
    agent = registry.get("agent-a")
    assert agent.buffer[0].event["text"] == "salut"
    assert agent.buffer[0].event["source"] == {
        "platform": "telegram", "chat_id": "alice", "chat_type": "dm",
        "user_id": "alice", "user_name": "alice", "message_id": agent.buffer[0].event["message_id"],
    }
    assert driver.calls == [("resume", "agent-a")]
    transcript = await (await client.get("/api/channel/transcript?bot_id=bot-a")).json()
    assert [m["text"] for m in transcript["messages"]] == ["salut"]


async def test_non_owner_is_refused_without_waking(env):
    registry, driver, client = env
    resp = await client.post("/api/channel/messages", headers=as_user("bob"),
                             json={"bot_id": "bot-a", "user_id": "alice", "text": "intrus"})
    assert resp.status == 403
    assert (await resp.json())["error"] == "bob n'est pas autorisé à parler à bot-a"
    assert driver.calls == [] and registry.get("agent-a").buffer == []
    assert registry.get("agent-a").state == State.SUSPENDED
    assert registry.events[-1].kind == "channel.rejected"
    assert registry.events[-1].detail == "bob is not the owner of bot-a (message)"


async def test_unknown_bot_and_bad_body(env):
    _, _, client = env
    assert (await client.post("/api/channel/messages",
                              json={"bot_id": "bot-z", "text": "t"})).status == 404
    assert (await client.post("/api/channel/messages", json={"bot_id": "bot-a"})).status == 400


async def test_input_validation(env):
    _, _, client = env
    # Non-string bot_id
    assert (await client.post("/api/channel/messages",
                              json={"bot_id": 123, "text": "t"})).status == 400
    # Non-string text
    assert (await client.post("/api/channel/messages",
                              json={"bot_id": "bot-a", "text": 123})).status == 400
    # Non-dict body (array)
    assert (await client.post("/api/channel/messages", json=[])).status == 400
    # Non-dict body (string)
    assert (await client.post("/api/channel/messages", json="x")).status == 400
    # Malformed JSON
    resp = await client.post("/api/channel/messages", data=b"not json",
                             headers={"Content-Type": "application/json"})
    assert resp.status == 400
    # Missing transcript bot
    assert (await client.get("/api/channel/transcript")).status == 400


async def test_post_without_json_content_type_is_refused(env):
    registry, driver, client = env
    body = b'{"bot_id": "bot-a", "text": "forged"}'
    for content_type in ("text/plain", "application/x-www-form-urlencoded"):
        resp = await client.post("/api/channel/messages", data=body,
                                 headers={"Content-Type": content_type})
        assert resp.status == 415
    assert (await client.post("/api/channel/messages", data=body)).status == 415
    assert registry.get("agent-a").buffer == [] and driver.calls == []


async def test_agent_status_tells_which_agent_is_behind_a_bot_without_waking_it(env):
    registry, driver, client = env
    resp = await client.get("/api/channel/agent?bot_id=bot-a")
    assert resp.status == 200
    assert await resp.json() == {"agent_id": "agent-a", "owner": "alice", "state": "suspended",
                                 "buffered": 0}
    await client.post("/api/channel/messages", headers={"Content-Type": "application/json"},
                      json={"bot_id": "bot-a", "text": "salut"})
    status = await (await client.get("/api/channel/agent?bot_id=bot-a")).json()
    assert status["buffered"] == 1 and status["state"] == "starting"
    calls_before = list(driver.calls)
    await client.get("/api/channel/agent?bot_id=bot-b", headers=as_user("bob"))
    assert driver.calls == calls_before  # reading the status never wakes anyone
    assert not any(e.kind == "channel.rejected" for e in registry.events)
    assert (await client.get("/api/channel/agent?bot_id=bot-z")).status == 404
    assert (await client.get("/api/channel/agent")).status == 400


async def test_bot_directory_only_lists_the_signed_in_users_bots(env):
    _, _, client = env
    resp = await client.get("/api/channel/bots")
    assert resp.status == 200
    assert await resp.json() == {"user": "alice", "bots": [{"bot_id": "bot-a", "agent_id": "agent-a"}]}
    assert await (await client.get("/api/channel/bots", headers=as_user("carol"))).json() == {
        "user": "carol", "bots": []}


async def test_a_user_cannot_read_another_users_conversation(env):
    registry, _, client = env
    await client.post("/api/channel/messages", json={"bot_id": "bot-a", "text": "secret d'alice"})
    for query in ("bot_id=bot-a", "bot_id=bot-a&user_id=alice"):
        resp = await client.get(f"/api/channel/transcript?{query}", headers=as_user("bob"))
        assert resp.status == 403
    assert registry.events[-1].detail == "bob is not the owner of bot-a (transcript)"
    own = await (await client.get("/api/channel/transcript?bot_id=bot-b", headers=as_user("bob"))).json()
    assert own == {"messages": []}


async def test_only_the_owner_sees_the_status_of_its_agent(env):
    _, _, client = env
    assert (await client.get("/api/channel/agent?bot_id=bot-a", headers=as_user("bob"))).status == 403
