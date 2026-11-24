"""In-memory registry: each agent's lifecycle state, inbound buffer and an events log."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from enum import StrEnum

from mhg.config import AgentConfig


def clip(text: str, limit: int = 60) -> str:
    """One-line excerpt for event details."""
    flat = " ".join(text.split())
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


class State(StrEnum):
    STOPPED = "stopped"
    STARTING = "starting"
    RUNNING = "running"
    DRAINING = "draining"
    SUSPENDED = "suspended"
    ERROR = "error"


ASLEEP = frozenset({State.STOPPED, State.SUSPENDED, State.ERROR})


@dataclass
class BufferedEvent:
    buffer_id: str
    event: dict


@dataclass
class AgentRuntime:
    config: AgentConfig
    state: State = State.STOPPED
    buffer: list[BufferedEvent] = field(default_factory=list)
    wake_requested: bool = False
    last_activity: float | None = None

    @property
    def id(self) -> str:
        return self.config.id


@dataclass(frozen=True)
class LogEntry:
    at: float
    agent_id: str
    kind: str
    detail: str


class Registry:
    def __init__(
        self,
        configs: Iterable[AgentConfig],
        clock: Callable[[], float] = time.time,
        max_events: int = 100,
    ) -> None:
        self._agents = {config.id: AgentRuntime(config) for config in configs}
        self._clock = clock
        self.events: deque[LogEntry] = deque(maxlen=max_events)

    def get(self, agent_id: str) -> AgentRuntime:
        return self._agents[agent_id]

    def find(self, agent_id: str) -> AgentRuntime | None:
        return self._agents.get(agent_id)

    def by_bot(self, bot_id: str) -> AgentRuntime | None:
        return next((a for a in self._agents.values() if a.config.bot_id == bot_id), None)

    def all(self) -> list[AgentRuntime]:
        return list(self._agents.values())

    def log(self, agent_id: str, kind: str, detail: str = "") -> None:
        self.events.append(LogEntry(self._clock(), agent_id, kind, detail))

    def touch(self, agent: AgentRuntime) -> None:
        agent.last_activity = self._clock()

    def set_state(self, agent: AgentRuntime, state: State, reason: str) -> None:
        if agent.state == state:
            return
        previous, agent.state = agent.state, state
        if state == State.RUNNING:
            agent.wake_requested = False
        self.log(agent.id, "state", f"{previous} → {state} ({reason})")

    async def wait_for_state(
        self, agent: AgentRuntime, state: State, timeout: float, poll: float = 0.1
    ) -> bool:
        deadline = asyncio.get_running_loop().time() + timeout
        while agent.state != state:
            if asyncio.get_running_loop().time() >= deadline:
                return False
            await asyncio.sleep(poll)
        return True
