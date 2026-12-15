"""gVisor backend: each agent is a Docker container in a gVisor sandbox (runsc), whose
user-space kernel (the Sentry) answers the agent's system calls instead of the host kernel.
mode="pause" freezes the sandbox, which keeps its RAM; mode="stop" stops it."""

from __future__ import annotations

from mhg.machines.sandboxed import SandboxedDriver

GVISOR_RUNTIME = "io.containerd.runsc.v1"


class GvisorDriver(SandboxedDriver):
    runtime = GVISOR_RUNTIME
    sandbox = "gVisor"
