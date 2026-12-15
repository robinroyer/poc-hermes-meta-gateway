"""gVisor backend: each agent is a Docker container in a gVisor sandbox (runsc), whose
user-space kernel (the Sentry) answers the agent's system calls instead of the host kernel.
mode="pause" freezes the sandbox, which keeps its RAM; mode="stop" stops it."""

from __future__ import annotations

from mhg.machines.sandboxed import SandboxedDriver

GVISOR_RUNTIME = "runsc"  # registered by `runsc install` (see README)


class GvisorDriver(SandboxedDriver):
    runtime = GVISOR_RUNTIME
    sandbox = "gVisor"
