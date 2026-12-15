import pytest

from mhg.machines.base import MachineError
from mhg.machines.gvisor import GVISOR_RUNTIME, GvisorDriver
from tests.unit.test_kata_driver import FakeContainer, client_for


async def test_drives_a_container_on_the_gvisor_runtime():
    container = FakeContainer(GVISOR_RUNTIME)
    driver = GvisorDriver(client=client_for(container))
    await driver.start("agent-a")
    await driver.suspend("agent-a")
    await driver.resume("agent-a")
    assert container.calls == ["start", "pause", "unpause"]


async def test_refuses_a_container_that_is_not_in_a_gvisor_sandbox():
    container = FakeContainer("runc")
    with pytest.raises(MachineError, match="mhg-agent-a runs on runc, not on gVisor"):
        await GvisorDriver(client=client_for(container)).start("agent-a")
    assert container.calls == []


def test_gvisor_uses_the_runsc_containerd_shim():
    assert GVISOR_RUNTIME == "io.containerd.runsc.v1"
