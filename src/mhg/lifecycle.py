"""Per-agent wake/sleep decisions. Hermes decides when it is idle (relay going_idle +
POST /sleep); we decide when it must wake (buffered inbound, cron due, admin)."""

from __future__ import annotations

import asyncio
import hmac
import math
import time
from collections.abc import Callable

from aiohttp import web

from mhg.machines.base import MachineDriver, MachineError, MachineStatus
from mhg.registry import ASLEEP, AgentRuntime, Registry, State

_STATE_AT_BOOT = {MachineStatus.RUNNING: State.STARTING, MachineStatus.SUSPENDED: State.SUSPENDED}


def _duration(seconds: float) -> str:
    whole = math.ceil(seconds)
    minutes, secs = divmod(whole, 60)
    if not minutes:
        return f"{secs}s"
    return f"{minutes}m {secs}s" if secs else f"{minutes}m"


class SuspendError(Exception):
    """Driver failure during suspend."""


class Lifecycle:
    def __init__(
        self,
        registry: Registry,
        driver: MachineDriver,
        wake_timeout_s: float = 120.0,
        suspend_settle_s: float = 0.0,
        min_uptime_s: float = 0.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self._registry = registry
        self._driver = driver
        self._wake_timeout_s = wake_timeout_s
        self._suspend_settle_s = suspend_settle_s
        self._min_uptime_s = min_uptime_s
        self._clock = clock
        self._waking: dict[str, asyncio.Task] = {}
        self._up_since: dict[str, float] = {}  # when each machine was last powered on

    @property
    def wake_timeout_s(self) -> float:
        return self._wake_timeout_s

    async def sync_from_machines(self) -> None:
        for agent in self._registry.all():
            status = await self._driver.status(agent.id)
            state = _STATE_AT_BOOT.get(status, State.STOPPED)
            self._registry.set_state(agent, state, f"machine {status}")
            if status == MachineStatus.RUNNING:
                self._up_since[agent.id] = self._clock()  # real start unknown: count from now

    def note_connected(self, agent_id: str) -> None:
        """The agent's relay connected. A machine the gateway did not power on itself (started by
        the launcher, or before the gateway) has no known start: its uptime counts from here."""
        self._up_since.setdefault(agent_id, self._clock())

    def ensure_awake(self, agent: AgentRuntime, reason: str) -> asyncio.Task | None:
        if agent.state == State.RUNNING:
            return None
        agent.wake_requested = True
        task = self._waking.get(agent.id)
        waking = task is not None and not task.done()
        # STARTING without a wake task: nobody watches for the handshake (socket closed
        # unexpectedly, or the machine was found running at boot).
        orphaned = agent.state == State.STARTING and not waking
        if agent.state not in ASLEEP and not orphaned:
            return None
        if not waking:
            task = asyncio.create_task(self._wake(agent, reason))
            self._waking[agent.id] = task
        return task

    async def sleep(self, agent: AgentRuntime) -> bool:
        await asyncio.sleep(self._suspend_settle_s)
        refusal = self._sleep_refusal(agent)
        if refusal:
            self._registry.log(agent.id, "idle.sleep", f"refused ({refusal})")
            return False
        try:
            await self._driver.suspend(agent.id)
        except MachineError as exc:
            self._registry.set_state(agent, State.ERROR, f"suspend failed: {exc}")
            self._registry.log(agent.id, "idle.sleep", f"refused (suspend failed: {exc})")
            raise SuspendError(f"suspend failed: {exc}") from exc
        self._registry.set_state(agent, State.SUSPENDED, "idle")
        self._registry.log(agent.id, "idle.sleep", "accepted (machine suspended)")
        # Guard against lost-wakeup race: if work arrived during suspend, wake the agent
        if agent.buffer or agent.wake_requested:
            self.ensure_awake(agent, "work arrived during suspend")
        return True

    def _sleep_refusal(self, agent: AgentRuntime) -> str | None:
        if agent.state != State.DRAINING:
            return "not draining"
        if agent.buffer:
            return "pending inbound"
        if agent.wake_requested:
            return "wake requested"
        left = self._uptime_left_s(agent.id)
        if left > 0:
            return f"minimum uptime: {_duration(left)} left"
        return None

    def _uptime_left_s(self, agent_id: str) -> float:
        up_since = self._up_since.get(agent_id)
        if up_since is None:
            return 0.0
        return self._min_uptime_s - (self._clock() - up_since)

    async def _wake(self, agent: AgentRuntime, reason: str) -> None:
        self._registry.log(agent.id, "wake", reason)
        self._registry.set_state(agent, State.STARTING, reason)
        try:
            await self._power_on(agent.id)
        except Exception as exc:  # noqa: BLE001 - any driver failure leaves the agent in error
            self._registry.set_state(agent, State.ERROR, f"wake failed: {exc}")
            return
        if (
            not await self._registry.wait_for_state(agent, State.RUNNING, self._wake_timeout_s)
            and agent.state == State.STARTING
        ):
            self._registry.set_state(agent, State.ERROR, "no relay handshake in time")

    async def _power_on(self, agent_id: str) -> None:
        status = await self._driver.status(agent_id)
        if status == MachineStatus.SUSPENDED:
            await self._driver.resume(agent_id)
        elif status != MachineStatus.RUNNING:
            await self._driver.start(agent_id)
        else:
            return
        self._up_since[agent_id] = self._clock()

    def add_routes(self, app: web.Application, token_for: Callable[[str], str]) -> None:
        async def authorized_agent(request: web.Request) -> AgentRuntime:
            agent = self._registry.find(request.match_info["agent_id"])
            if agent is None:
                raise web.HTTPNotFound()
            given = request.query.get("token", "")
            expected = token_for(agent.id)
            if not hmac.compare_digest(given.encode(), expected.encode()):
                raise web.HTTPUnauthorized()
            return agent

        async def sleep(request: web.Request) -> web.Response:
            agent = await authorized_agent(request)
            try:
                if await self.sleep(agent):
                    return web.json_response({"ok": True})
                return web.json_response({"ok": False}, status=409)
            except SuspendError:
                return web.json_response({"ok": False}, status=502)

        async def wake(request: web.Request) -> web.Response:
            agent = await authorized_agent(request)
            self._registry.log(agent.id, "idle.wake_url", "wake URL called")
            self.ensure_awake(agent, "wake url")
            return web.json_response({"ok": True})

        app.router.add_post("/sleep/{agent_id}", sleep)
        app.router.add_route("*", "/wake/{agent_id}", wake)
