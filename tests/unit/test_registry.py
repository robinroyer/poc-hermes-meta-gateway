import asyncio

from mhg.registry import Registry, State


def test_by_bot_and_state_transitions_are_logged(agent_configs):
    registry = Registry(agent_configs, clock=lambda: 42.0)
    agent = registry.by_bot("bot-b")
    assert agent.id == "agent-b" and agent.state == State.STOPPED
    registry.set_state(agent, State.STARTING, "message")
    registry.set_state(agent, State.STARTING, "again")  # no-op, not logged
    assert [e.kind for e in registry.events] == ["state"]
    assert registry.events[-1].detail == "stopped → starting (message)"
    assert registry.by_bot("nope") is None


def test_running_clears_wake_requested(agent_configs):
    registry = Registry(agent_configs)
    agent = registry.get("agent-a")
    agent.wake_requested = True
    registry.set_state(agent, State.RUNNING, "relay connected")
    assert agent.wake_requested is False


async def test_wait_for_state(agent_configs):
    registry = Registry(agent_configs)
    agent = registry.get("agent-a")
    asyncio.get_running_loop().call_later(0.05, registry.set_state, agent, State.RUNNING, "x")
    assert await registry.wait_for_state(agent, State.RUNNING, timeout=1.0)
    assert not await registry.wait_for_state(agent, State.DRAINING, timeout=0.2)
