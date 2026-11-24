"""In-memory driver for tests."""

from __future__ import annotations

from mhg.machines.base import MachineError, MachineStatus

_RESULT = {
    "start": MachineStatus.RUNNING,
    "suspend": MachineStatus.SUSPENDED,
    "resume": MachineStatus.RUNNING,
}


class FakeDriver:
    def __init__(self, statuses: dict[str, MachineStatus] | None = None) -> None:
        self.statuses = dict(statuses or {})
        self.calls: list[tuple[str, str]] = []
        self.fail_on: set[str] = set()

    async def start(self, agent_id: str) -> None:
        self._apply("start", agent_id)

    async def suspend(self, agent_id: str) -> None:
        self._apply("suspend", agent_id)

    async def resume(self, agent_id: str) -> None:
        self._apply("resume", agent_id)

    async def status(self, agent_id: str) -> MachineStatus:
        return self.statuses.get(agent_id, MachineStatus.ABSENT)

    def _apply(self, op: str, agent_id: str) -> None:
        self.calls.append((op, agent_id))
        if op in self.fail_on:
            raise MachineError(f"{op} failed for {agent_id}")
        self.statuses[agent_id] = _RESULT[op]
