"""Docker backend. mode="pause" freezes the container (RAM kept, sub-second resume);
mode="stop" stops it (Hermes reboots on resume)."""

from __future__ import annotations

import asyncio
from typing import Literal

import docker
from docker.errors import DockerException, NotFound

from mhg.machines.base import MachineError, MachineStatus

_STATUS = {
    "running": MachineStatus.RUNNING,
    "paused": MachineStatus.SUSPENDED,
    "restarting": MachineStatus.RUNNING,
}


def container_name(agent_id: str) -> str:
    return f"mhg-{agent_id}"


class DockerDriver:
    def __init__(self, mode: Literal["pause", "stop"] = "pause", client=None) -> None:
        self._mode = mode
        self._client = client or docker.from_env()

    async def start(self, agent_id: str) -> None:
        await self._run(agent_id, lambda c: c.start())

    async def suspend(self, agent_id: str) -> None:
        await self._run(agent_id, lambda c: c.pause() if self._mode == "pause" else c.stop(timeout=15))

    async def resume(self, agent_id: str) -> None:
        await self._run(agent_id, lambda c: c.unpause() if self._mode == "pause" else c.start())

    async def status(self, agent_id: str) -> MachineStatus:
        def read() -> MachineStatus:
            try:
                container = self._client.containers.get(container_name(agent_id))
            except NotFound:
                return MachineStatus.ABSENT
            return _STATUS.get(container.status, MachineStatus.STOPPED)

        return await asyncio.to_thread(read)

    def _container(self, agent_id: str):
        return self._client.containers.get(container_name(agent_id))

    async def _run(self, agent_id: str, operation) -> None:
        def call() -> None:
            operation(self._container(agent_id))

        try:
            await asyncio.to_thread(call)
        except DockerException as exc:
            raise MachineError(str(exc)) from exc
