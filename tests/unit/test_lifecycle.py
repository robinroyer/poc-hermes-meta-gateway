import asyncio

import pytest
from aiohttp import web

from mhg.lifecycle import Lifecycle, SuspendError
from mhg.machines.base import MachineStatus
from mhg.machines.fake import FakeDriver
from mhg.registry import BufferedEvent, Registry, State


def make(agent_configs, statuses, wake_timeout_s=1.0):
    registry = Registry(agent_configs)
    driver = FakeDriver(statuses)
    return registry, driver, Lifecycle(registry, driver, wake_timeout_s=wake_timeout_s)


class SlowFakeDriver(FakeDriver):
    """FakeDriver that suspends asynchronously to simulate I/O."""

    async def suspend(self, agent_id: str) -> None:
        await asyncio.sleep(0.001)  # simulate I/O delay
        self._apply("suspend", agent_id)


async def test_sync_from_machines(agent_configs):
    registry, _, lifecycle = make(
        agent_configs, {"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.RUNNING}
    )
    await lifecycle.sync_from_machines()
    assert registry.get("agent-a").state == State.SUSPENDED
    assert registry.get("agent-b").state == State.STARTING


async def test_wake_resumes_only_the_target_once(agent_configs):
    registry, driver, lifecycle = make(
        agent_configs, {"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.SUSPENDED}
    )
    await lifecycle.sync_from_machines()
    agent = registry.get("agent-a")
    first = lifecycle.ensure_awake(agent, "message")
    second = lifecycle.ensure_awake(agent, "message")
    assert first is second
    await asyncio.sleep(0)  # let the wake task power the machine on
    registry.set_state(agent, State.RUNNING, "handshake")  # what the relay does on hello
    await first
    assert driver.calls == [("resume", "agent-a")]
    assert registry.get("agent-b").state == State.SUSPENDED


async def test_wake_starts_a_stopped_machine_and_errors_without_handshake(agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.STOPPED}, 0.2)
    agent = registry.get("agent-a")
    await lifecycle.ensure_awake(agent, "cron j1")
    assert driver.calls == [("start", "agent-a")]
    assert agent.state == State.ERROR


async def test_orphaned_starting_agent_is_woken_and_errors_without_handshake(agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.STOPPED}, 0.2)
    agent = registry.get("agent-a")
    agent.state = State.STARTING  # e.g. relay socket closed, or found running at gateway boot
    task = lifecycle.ensure_awake(agent, "message")
    assert task is not None and agent.wake_requested
    await task
    assert driver.calls == [("start", "agent-a")]
    assert agent.state == State.ERROR


async def test_orphaned_starting_agent_on_running_machine_is_not_restarted(agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.RUNNING}, 0.2)
    await lifecycle.sync_from_machines()
    agent = registry.get("agent-a")
    await lifecycle.ensure_awake(agent, "admin")
    assert driver.calls == []
    assert agent.state == State.ERROR


async def test_starting_agent_with_a_live_wake_task_keeps_a_single_flight(agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.STOPPED})
    agent = registry.get("agent-a")
    agent.state = State.STARTING
    first = lifecycle.ensure_awake(agent, "message")
    second = lifecycle.ensure_awake(agent, "admin")
    assert first is not None and second is None  # the live wake task already covers it
    await asyncio.sleep(0)
    registry.set_state(agent, State.RUNNING, "handshake")
    await first
    assert driver.calls == [("start", "agent-a")]


async def test_wake_failure_sets_error(agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.SUSPENDED})
    driver.fail_on.add("resume")
    agent = registry.get("agent-a")
    agent.state = State.SUSPENDED
    await lifecycle.ensure_awake(agent, "message")
    assert agent.state == State.ERROR


async def test_ensure_awake_is_noop_when_running_and_flags_when_draining(agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.RUNNING})
    agent = registry.get("agent-a")
    agent.state = State.RUNNING
    assert lifecycle.ensure_awake(agent, "cron") is None and not agent.wake_requested
    agent.state = State.DRAINING
    assert lifecycle.ensure_awake(agent, "message") is None and agent.wake_requested
    assert driver.calls == []


async def test_sleep_rules(agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.RUNNING})
    agent = registry.get("agent-a")
    agent.state = State.RUNNING
    assert not await lifecycle.sleep(agent)  # not draining
    agent.state = State.DRAINING
    agent.buffer.append(BufferedEvent("b1", {}))
    assert not await lifecycle.sleep(agent)  # pending inbound
    agent.buffer.clear()
    agent.wake_requested = True
    assert not await lifecycle.sleep(agent)  # pending wake (cron due)
    agent.wake_requested = False
    assert await lifecycle.sleep(agent)
    assert agent.state == State.SUSPENDED and driver.calls == [("suspend", "agent-a")]


async def test_routes_check_token(aiohttp_client, agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.RUNNING})
    app = web.Application()
    lifecycle.add_routes(app, token_for=lambda agent_id: f"tok-{agent_id}")
    client = await aiohttp_client(app)
    assert (await client.post("/sleep/agent-a?token=bad")).status == 401
    assert (await client.post("/sleep/nobody?token=tok-nobody")).status == 404
    assert (await client.post("/sleep/agent-a?token=tok-agent-a")).status == 409
    registry.get("agent-a").state = State.DRAINING
    assert (await client.post("/sleep/agent-a?token=tok-agent-a")).status == 200
    assert (await client.get("/wake/agent-a?token=tok-agent-a")).status == 200
    await asyncio.sleep(0)  # let the wake task run
    assert ("resume", "agent-a") in driver.calls


async def test_routes_reject_non_ascii_token(aiohttp_client, agent_configs):
    _, _, lifecycle = make(agent_configs, {"agent-a": MachineStatus.RUNNING})
    app = web.Application()
    lifecycle.add_routes(app, token_for=lambda agent_id: f"tok-{agent_id}")
    client = await aiohttp_client(app)
    assert (await client.post("/sleep/agent-a?token=é")).status == 401


async def test_sleep_wakes_agent_if_work_arrives_during_suspend(agent_configs):
    registry = Registry(agent_configs)
    driver = SlowFakeDriver({"agent-a": MachineStatus.RUNNING})
    lifecycle = Lifecycle(registry, driver, wake_timeout_s=1.0)
    agent = registry.get("agent-a")
    agent.state = State.DRAINING

    async def buffer_event_soon():
        await asyncio.sleep(0.0005)  # let suspend start
        agent.buffer.append(BufferedEvent("b1", {}))

    task = asyncio.create_task(buffer_event_soon())
    result = await lifecycle.sleep(agent)
    await task

    # sleep should still return True (suspend did happen)
    assert result is True
    # but the agent should have been re-woken by ensure_awake
    await asyncio.sleep(0)  # let wake task run
    registry.set_state(agent, State.RUNNING, "handshake")
    await asyncio.sleep(0)  # let wake task complete
    assert agent.state == State.RUNNING
    assert ("suspend", "agent-a") in driver.calls
    assert ("resume", "agent-a") in driver.calls


async def test_sleep_handles_suspend_failure(agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.RUNNING})
    agent = registry.get("agent-a")
    agent.state = State.DRAINING
    driver.fail_on.add("suspend")
    try:
        await lifecycle.sleep(agent)
        assert False, "should raise SuspendError"
    except SuspendError:
        pass
    assert agent.state == State.ERROR


async def test_routes_suspend_failure_returns_502(aiohttp_client, agent_configs):
    registry = Registry(agent_configs)
    driver = FakeDriver({"agent-a": MachineStatus.RUNNING})
    lifecycle = Lifecycle(registry, driver)
    app = web.Application()
    lifecycle.add_routes(app, token_for=lambda agent_id: f"tok-{agent_id}")
    client = await aiohttp_client(app)
    agent = registry.get("agent-a")
    agent.state = State.DRAINING
    driver.fail_on.add("suspend")
    response = await client.post("/sleep/agent-a?token=tok-agent-a")
    assert response.status == 502
    assert agent.state == State.ERROR


async def test_sleep_settles_before_suspending_and_refuses_work_that_arrived_meanwhile(
    agent_configs,
):
    registry = Registry(agent_configs)
    driver = FakeDriver({"agent-a": MachineStatus.RUNNING})
    lifecycle = Lifecycle(registry, driver, suspend_settle_s=0.05)
    agent = registry.get("agent-a")
    agent.state = State.DRAINING

    sleeping = asyncio.create_task(lifecycle.sleep(agent))
    await asyncio.sleep(0.01)
    assert driver.calls == []  # still settling
    agent.wake_requested = True  # e.g. a message buffered during the settle window

    assert await sleeping is False
    assert driver.calls == []


def sleep_events(registry) -> list[str]:
    return [e.detail for e in registry.events if e.kind == "idle.sleep"]


async def test_accepted_sleep_is_logged(agent_configs):
    registry, _, lifecycle = make(agent_configs, {"agent-a": MachineStatus.RUNNING})
    agent = registry.get("agent-a")
    agent.state = State.DRAINING
    await lifecycle.sleep(agent)
    assert sleep_events(registry) == ["accepted (machine suspended)"]


async def test_refused_sleep_logs_its_reason(agent_configs):
    registry, _, lifecycle = make(agent_configs, {"agent-a": MachineStatus.RUNNING})
    agent = registry.get("agent-a")
    agent.state = State.RUNNING
    await lifecycle.sleep(agent)
    agent.state = State.DRAINING
    agent.buffer.append(BufferedEvent("b1", {}))
    await lifecycle.sleep(agent)
    agent.buffer.clear()
    agent.wake_requested = True
    await lifecycle.sleep(agent)
    assert sleep_events(registry) == [
        "refused (not draining)", "refused (pending inbound)", "refused (wake requested)"]


async def test_failed_suspend_logs_a_refused_sleep(agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.RUNNING})
    agent = registry.get("agent-a")
    agent.state = State.DRAINING
    driver.fail_on.add("suspend")
    with pytest.raises(SuspendError):
        await lifecycle.sleep(agent)
    assert [d.split(":")[0] for d in sleep_events(registry)] == ["refused (suspend failed"]


async def test_wake_url_call_is_logged(aiohttp_client, agent_configs):
    registry, _, lifecycle = make(agent_configs, {"agent-a": MachineStatus.RUNNING})
    app = web.Application()
    lifecycle.add_routes(app, token_for=lambda agent_id: f"tok-{agent_id}")
    client = await aiohttp_client(app)
    await client.get("/wake/agent-a?token=tok-agent-a")
    assert [e.detail for e in registry.events if e.kind == "idle.wake_url"] == ["wake URL called"]


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def make_with_min_uptime(agent_configs, statuses, min_uptime_s):
    registry = Registry(agent_configs)
    driver = FakeDriver(statuses)
    clock = Clock()
    lifecycle = Lifecycle(registry, driver, wake_timeout_s=1.0, min_uptime_s=min_uptime_s, clock=clock)
    return registry, driver, lifecycle, clock


async def test_a_woken_machine_is_not_suspended_before_its_minimum_uptime(agent_configs):
    registry, driver, lifecycle, clock = make_with_min_uptime(
        agent_configs, {"agent-a": MachineStatus.SUSPENDED}, min_uptime_s=600)
    await lifecycle.sync_from_machines()
    agent = registry.get("agent-a")
    task = lifecycle.ensure_awake(agent, "message")
    await asyncio.sleep(0)
    registry.set_state(agent, State.RUNNING, "handshake")
    await task

    clock.now += 599
    agent.state = State.DRAINING
    assert not await lifecycle.sleep(agent)
    assert registry.events[-1].kind == "idle.sleep"
    assert registry.events[-1].detail == "refused (minimum uptime: 1s left)"
    assert ("suspend", "agent-a") not in driver.calls

    clock.now += 1
    assert await lifecycle.sleep(agent)
    assert agent.state == State.SUSPENDED


async def test_a_machine_found_running_at_boot_counts_its_uptime_from_then(agent_configs):
    registry, _, lifecycle, clock = make_with_min_uptime(
        agent_configs, {"agent-a": MachineStatus.RUNNING}, min_uptime_s=600)
    await lifecycle.sync_from_machines()
    agent = registry.get("agent-a")
    agent.state = State.DRAINING
    clock.now += 120
    assert not await lifecycle.sleep(agent)
    assert registry.events[-1].detail == "refused (minimum uptime: 8m left)"


async def test_minimum_uptime_does_not_restart_after_a_refused_sleep(agent_configs):
    """Hermes re-dials after a refusal: that reconnect must not reset the uptime clock."""
    registry, _, lifecycle, clock = make_with_min_uptime(
        agent_configs, {"agent-a": MachineStatus.RUNNING}, min_uptime_s=60)
    await lifecycle.sync_from_machines()
    agent = registry.get("agent-a")
    agent.state = State.DRAINING
    assert not await lifecycle.sleep(agent)
    registry.set_state(agent, State.RUNNING, "re-dial")
    clock.now += 60
    agent.state = State.DRAINING
    assert await lifecycle.sleep(agent)


async def test_a_machine_started_outside_the_gateway_counts_its_uptime_from_its_first_connection(
        agent_configs):
    registry, _, lifecycle, clock = make_with_min_uptime(agent_configs, {}, min_uptime_s=600)
    await lifecycle.sync_from_machines()  # absent at boot: started later by someone else
    agent = registry.get("agent-a")
    lifecycle.note_connected(agent.id)
    clock.now += 300
    lifecycle.note_connected(agent.id)  # a later re-dial keeps the first time
    agent.state = State.DRAINING
    assert not await lifecycle.sleep(agent)
    assert registry.events[-1].detail == "refused (minimum uptime: 5m left)"
