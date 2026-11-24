"""Machine backend abstraction: anything that can start, suspend and resume an agent."""

from __future__ import annotations

from enum import StrEnum
from typing import Protocol


class MachineStatus(StrEnum):
    ABSENT = "absent"
    RUNNING = "running"
    SUSPENDED = "suspended"
    STOPPED = "stopped"


class MachineError(Exception):
    """A machine operation failed."""


class MachineDriver(Protocol):
    async def start(self, agent_id: str) -> None: ...
    async def suspend(self, agent_id: str) -> None: ...
    async def resume(self, agent_id: str) -> None: ...
    async def status(self, agent_id: str) -> MachineStatus: ...
