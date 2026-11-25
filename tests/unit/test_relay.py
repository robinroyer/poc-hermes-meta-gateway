import asyncio
import json

import pytest
from aiohttp import web

from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineStatus
from mhg.machines.fake import FakeDriver
from mhg.registry import BufferedEvent, Registry, State
from mhg.relay import RelayHub
from mhg.transcripts import Transcripts
from tests.unit.fake_hermes import FakeHermes

SECRETS = {"agent-a": "sa", "agent-b": "sb"}


def event(text: str) -> dict:
    return {"text": text, "message_type": "text",
            "source": {"platform": "telegram", "chat_id": "alice", "chat_type": "dm",
                       "user_id": "alice", "user_name": "alice"}}


def logged(registry, kind: str) -> list[str]:
    return [e.detail for e in registry.events if e.kind == kind]


async def wait_until(condition, timeout: float = 2.0) -> None:
    async with asyncio.timeout(timeout):
        while not condition():
            await asyncio.sleep(0.01)


@pytest.fixture
async def env(aiohttp_client, agent_configs):
    registry = Registry(agent_configs)
    driver = FakeDriver({"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.SUSPENDED})
    lifecycle = Lifecycle(registry, driver, wake_timeout_s=5)
    await lifecycle.sync_from_machines()
    transcripts = Transcripts()
    hub = RelayHub(registry, lifecycle, transcripts, secret_for=SECRETS.get)
    app = web.Application()
    hub.add_routes(app)
    client = await aiohttp_client(app)
    return registry, driver, hub, transcripts, client


async def test_bad_token_closes_4401(env):
    *_, client = env
    hermes = FakeHermes(client, "agent-a", "wrong", "bot-a")
    await hermes.connect()
    assert (await hermes.recv())["code"] == 4401


async def test_bot_mismatch_closes_4403(env):
    *_, client = env
    hermes = FakeHermes(client, "agent-a", "sa", "bot-b")
    await hermes.connect()
    assert (await hermes.handshake())["code"] == 4403


async def test_handshake_then_live_delivery_and_outbound(env):
    registry, _, hub, transcripts, client = env
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    descriptor = await hermes.handshake()
    assert descriptor["type"] == "descriptor"
    assert descriptor["descriptor"]["contract_version"] == 1
    agent = registry.get("agent-a")
    assert agent.state == State.RUNNING and hub.is_connected("agent-a")

    await hub.deliver(agent, event("bonjour"))
    inbound = await hermes.recv()
    assert inbound["type"] == "inbound" and "bufferId" not in inbound

    await hermes.send({"type": "outbound", "requestId": "r1",
                       "action": {"op": "send", "chat_id": "alice", "content": "[agent-a] ok"}})
    result = await hermes.recv()
    assert result["type"] == "outbound_result" and result["requestId"] == "r1"
    assert result["result"]["success"] is True
    assert transcripts.get("bot-a", "alice")[0].text == "[agent-a] ok"


async def test_buffer_wakes_only_target_and_drains_exactly_once_in_order(env):
    registry, driver, hub, _, client = env
    agent = registry.get("agent-a")
    await hub.deliver(agent, event("one"))
    await hub.deliver(agent, event("two"))
    assert len(agent.buffer) == 2
    await asyncio.sleep(0)  # let the wake task run
    assert driver.calls == [("resume", "agent-a")]
    assert registry.get("agent-b").state == State.SUSPENDED

    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    first = await hermes.recv()
    assert first["event"]["text"] == "one" and first["bufferId"]
    assert agent.state == State.STARTING  # not live until drained
    await hermes.send({"type": "inbound_ack", "bufferId": first["bufferId"]})
    second = await hermes.recv()
    assert second["event"]["text"] == "two"
    await hermes.send({"type": "inbound_ack", "bufferId": second["bufferId"]})
    await hermes.send({"type": "inbound_ack", "bufferId": second["bufferId"]})  # duplicate ack ignored
    await registry.wait_for_state(agent, State.RUNNING, timeout=2)
    assert agent.buffer == [] and agent.state == State.RUNNING


async def test_going_idle_flips_to_buffered(env):
    registry, driver, hub, _, client = env
    agent = registry.get("agent-a")
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    await hermes.send({"type": "going_idle"})
    assert (await hermes.recv())["type"] == "going_idle_ack"
    assert agent.state == State.DRAINING
    await hermes.ws.close()
    await wait_until(lambda: not hub.is_connected("agent-a"))
    await hub.deliver(agent, event("late"))
    await asyncio.sleep(0)
    assert len(agent.buffer) == 1 and agent.wake_requested
    assert agent.state == State.DRAINING  # stays draining after the dormant close
    assert driver.calls == []  # not asleep yet: no machine action


async def test_unexpected_close_while_running_goes_starting(env):
    registry, _, _, _, client = env
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    await hermes.ws.close()
    agent = registry.get("agent-a")
    assert await registry.wait_for_state(agent, State.STARTING, timeout=2)


async def test_message_after_unexpected_close_wakes_the_agent_and_errors_without_handshake(env):
    registry, driver, hub, _, client = env
    driver.statuses["agent-a"] = MachineStatus.STOPPED  # the container died with the socket
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    await hermes.ws.close()
    agent = registry.get("agent-a")
    assert await registry.wait_for_state(agent, State.STARTING, timeout=2)
    await hub.deliver(agent, event("anyone there?"))
    await wait_until(lambda: driver.calls == [("start", "agent-a")])
    assert len(agent.buffer) == 1


async def test_relay_policy_is_accepted(env):
    *_, client = env
    assert (await client.post("/relay/policy", json={"platform": "telegram"})).status == 200


async def test_live_send_failure_buffers_the_event(env, monkeypatch):
    registry, _, hub, _, client = env
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    agent = registry.get("agent-a")

    async def broken_send(*_args, **_kwargs):
        raise ConnectionResetError("half-closed")

    monkeypatch.setattr(hub._sessions["agent-a"].ws, "send_str", broken_send)
    await hub.deliver(agent, event("fragile"))
    assert [b.event["text"] for b in agent.buffer] == ["fragile"]
    assert [e.detail for e in registry.events if e.kind == "channel.message"] == [
        "alice → bot-a: fragile (buffered)"]


@pytest.mark.parametrize("junk", ["[]", "1", '"text"', "null", "{not json"])
async def test_junk_frames_do_not_kill_the_session(env, junk):
    *_, client = env
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    await hermes.ws.send_str(junk + "\n")
    await hermes.send({"type": "outbound", "requestId": "r2", "action": "not-a-dict"})
    result = await hermes.recv()
    assert result["requestId"] == "r2" and result["result"]["success"] is True


async def test_sink_failure_answers_with_an_unsuccessful_result(aiohttp_client, agent_configs):
    class BrokenSink:
        def handle_outbound(self, agent, action):
            raise ValueError("boom")

    registry = Registry(agent_configs)
    lifecycle = Lifecycle(registry, FakeDriver({}), wake_timeout_s=5)
    hub = RelayHub(registry, lifecycle, BrokenSink(), secret_for=SECRETS.get)
    app = web.Application()
    hub.add_routes(app)
    hermes = FakeHermes(await aiohttp_client(app), "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    await hermes.send({"type": "outbound", "requestId": "r3", "action": {"op": "send"}})
    result = await hermes.recv()
    assert result["result"] == {"success": False, "error": "boom"}
    await hermes.send({"type": "outbound", "requestId": "r4", "action": {"op": "send"}})
    assert (await hermes.recv())["requestId"] == "r4"  # session survived


async def test_ack_is_ignored_when_the_head_changed_since_it_was_sent(env):
    registry, _, hub, _, client = env
    agent = registry.get("agent-a")
    await hub.deliver(agent, event("one"))
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    first = await hermes.recv()
    agent.buffer[0] = BufferedEvent("replacement", event("other"))
    await hub._on_inbound_ack(hub._sessions["agent-a"], {"bufferId": first["bufferId"]})
    assert [b.buffer_id for b in agent.buffer] == ["replacement"]


async def test_frames_from_a_replaced_session_are_ignored(env):
    _, _, hub, transcripts, client = env
    old = FakeHermes(client, "agent-a", "sa", "bot-a")
    await old.connect()
    await old.handshake()
    stale_session = hub._sessions["agent-a"]
    new = FakeHermes(client, "agent-a", "sa", "bot-a")
    await new.connect()
    await new.handshake()
    stale_frame = {"type": "outbound", "requestId": "stale",
                   "action": {"op": "send", "chat_id": "alice", "content": "stale"}}
    await hub._on_text(stale_session, json.dumps(stale_frame) + "\n")
    assert transcripts.get("bot-a", "alice") == []


async def test_late_ack_after_going_idle_pops_the_entry_but_does_not_resume_the_agent(env):
    registry, _, hub, _, client = env
    agent = registry.get("agent-a")
    await hub.deliver(agent, event("one"))
    await hub.deliver(agent, event("two"))
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    first = await hermes.recv()
    await hermes.send({"type": "going_idle"})
    assert (await hermes.recv())["type"] == "going_idle_ack"
    await hermes.send({"type": "inbound_ack", "bufferId": first["bufferId"]})
    await hermes.send({"type": "outbound", "requestId": "sync", "action": {"op": "send"}})
    assert (await hermes.recv())["type"] == "outbound_result"  # nothing else was sent
    assert [b.event["text"] for b in agent.buffer] == ["two"]  # receipt honoured: no replay of "one"
    assert agent.state == State.DRAINING
    assert not hub._sessions["agent-a"].live


async def test_live_message_is_logged_as_channel_message(env):
    registry, _, hub, _, client = env
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    await hub.deliver(registry.get("agent-a"), event("bonjour"))
    assert logged(registry, "channel.message") == ["alice → bot-a: bonjour (live)"]


async def test_buffered_message_is_logged_once_as_channel_message(env):
    registry, _, hub, _, _ = env
    await hub.deliver(registry.get("agent-a"), event("one"))
    assert logged(registry, "channel.message") == ["alice → bot-a: one (buffered)"]
    assert logged(registry, "buffered") == []


async def test_long_message_text_is_clipped_to_sixty_characters(env):
    registry, _, hub, _, _ = env
    await hub.deliver(registry.get("agent-a"), event("x" * 100 + "\nsecond line"))
    detail = logged(registry, "channel.message")[0]
    clipped = detail.removeprefix("alice → bot-a: ").removesuffix(" (buffered)")
    assert len(clipped) == 60 and "\n" not in clipped


async def test_handshake_is_logged_as_relay_connected(env):
    registry, _, _, _, client = env
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    assert logged(registry, "relay.connected") == ["handshake (bot-a)"]


async def test_socket_close_is_logged_with_the_resulting_state(env):
    registry, _, _, _, client = env
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    await hermes.ws.close()
    await wait_until(lambda: logged(registry, "relay.closed"))
    assert logged(registry, "relay.closed") == ["socket closed (state: starting)"]


async def test_acknowledged_replay_is_logged_as_relay_drained(env):
    registry, _, hub, _, client = env
    agent = registry.get("agent-a")
    await hub.deliver(agent, event("one"))
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    first = await hermes.recv()
    await hermes.send({"type": "inbound_ack", "bufferId": first["bufferId"]})
    await wait_until(lambda: logged(registry, "relay.drained"))
    assert logged(registry, "relay.drained") == [first["bufferId"][:8]]


async def test_going_idle_is_logged_once_the_ack_is_sent(env):
    registry, _, _, _, client = env
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    await hermes.send({"type": "going_idle"})
    await hermes.recv()
    assert logged(registry, "idle.going_idle") == ["Hermes announced idle (ack sent)"]


@pytest.mark.parametrize("action, expected", [
    ({"op": "send", "chat_id": "alice", "content": "salut"}, "bot-a → alice: salut"),
    ({"op": "send_media", "chat_id": "alice", "source_url": "http://x/y.png"}, "bot-a → alice: http://x/y.png"),
    ({"op": "prompt", "chat_id": "alice", "content": "ok ?"}, "bot-a → alice: ok ?"),
])
async def test_agent_messages_are_logged_as_channel_reply(env, action, expected):
    registry, _, _, _, client = env
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    await hermes.send({"type": "outbound", "requestId": "r", "action": action})
    await hermes.recv()
    assert logged(registry, "channel.reply") == [expected]


async def test_typing_edit_and_chat_info_are_not_logged_as_replies(env):
    registry, _, _, _, client = env
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    for op in ("typing", "edit", "get_chat_info"):
        await hermes.send({"type": "outbound", "requestId": op, "action": {"op": op, "chat_id": "alice"}})
        await hermes.recv()
    assert logged(registry, "channel.reply") == []


async def test_the_relay_handshake_tells_the_lifecycle_the_agent_is_up(aiohttp_client, agent_configs):
    registry = Registry(agent_configs)
    lifecycle = Lifecycle(registry, FakeDriver({}), wake_timeout_s=5, min_uptime_s=600)
    hub = RelayHub(registry, lifecycle, Transcripts(), secret_for=SECRETS.get)
    app = web.Application()
    hub.add_routes(app)
    hermes = FakeHermes(await aiohttp_client(app), "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    agent = registry.get("agent-a")
    agent.state = State.DRAINING
    assert not await lifecycle.sleep(agent)
    assert "minimum uptime" in registry.events[-1].detail
