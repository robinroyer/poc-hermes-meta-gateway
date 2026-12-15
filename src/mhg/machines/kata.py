"""Kata Containers backend: each agent is a Docker container running in its own lightweight VM
(the Kata runtime). Suspend and resume work as with Docker: mode="pause" freezes the agent's
processes inside the VM, which keeps its RAM; mode="stop" shuts the VM down."""

from __future__ import annotations

from mhg.machines.sandboxed import SandboxedDriver

KATA_RUNTIME = "io.containerd.kata.v2"


class KataDriver(SandboxedDriver):
    runtime = KATA_RUNTIME
    sandbox = "Kata"
