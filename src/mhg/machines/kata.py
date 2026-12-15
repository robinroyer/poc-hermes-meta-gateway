"""Kata Containers backend: each agent is a Docker container running in its own lightweight VM
(the Kata runtime). Suspend and resume work as with Docker: mode="pause" freezes the agent's
processes inside the VM, which keeps its RAM; mode="stop" shuts the VM down."""

from __future__ import annotations

from mhg.machines.base import MachineError
from mhg.machines.docker import DockerDriver, container_name

KATA_RUNTIME = "io.containerd.kata.v2"


class KataDriver(DockerDriver):
    def _container(self, agent_id: str):
        container = super()._container(agent_id)
        runtime = container.attrs["HostConfig"]["Runtime"]
        if runtime != KATA_RUNTIME:
            raise MachineError(f"{container_name(agent_id)} runs on {runtime}, not on Kata")
        return container
