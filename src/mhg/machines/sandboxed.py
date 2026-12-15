"""Docker containers that a sandboxing runtime isolates from the host kernel. The lifecycle is
DockerDriver's; the driver refuses a container that does not run on its runtime, so a plain
container can never pass for a sandboxed one."""

from __future__ import annotations

from mhg.machines.base import MachineError
from mhg.machines.docker import DockerDriver, container_name


class SandboxedDriver(DockerDriver):
    runtime: str
    sandbox: str  # how errors name the sandbox

    def _container(self, agent_id: str):
        container = super()._container(agent_id)
        runtime = container.attrs["HostConfig"]["Runtime"]
        if runtime != self.runtime:
            raise MachineError(f"{container_name(agent_id)} runs on {runtime}, not on {self.sandbox}")
        return container
