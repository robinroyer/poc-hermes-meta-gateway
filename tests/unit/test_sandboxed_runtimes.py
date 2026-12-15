import docker
import pytest

from mhg.machines.base import MachineStatus
from mhg.machines.docker import container_name
from mhg.machines.gvisor import GvisorDriver
from mhg.machines.kata import KataDriver

DRIVERS = [pytest.param(KataDriver, marks=pytest.mark.kata, id="kata"),
           pytest.param(GvisorDriver, marks=pytest.mark.gvisor, id="gvisor")]
MODES = [("pause", MachineStatus.SUSPENDED), ("stop", MachineStatus.STOPPED)]


@pytest.fixture
def sandboxed_container(request):
    client = docker.from_env()
    name = container_name("sandbox-test")
    for old in client.containers.list(all=True, filters={"name": f"^{name}$"}):
        old.remove(force=True)
    client.images.pull("alpine", tag="3.20")  # containers.create does not pull
    container = client.containers.create("alpine:3.20", ["sleep", "3600"], name=name,
                                         runtime=request.param.runtime)
    yield container
    container.remove(force=True)


def kernel_seen_by(container) -> str:
    return container.exec_run(["uname", "-r"]).output.decode().strip()


@pytest.mark.parametrize("mode, asleep", MODES)
@pytest.mark.parametrize("sandboxed_container", DRIVERS, indirect=True)
async def test_driver_lifecycle_in_a_sandbox(sandboxed_container, mode, asleep, request):
    driver = request.node.callspec.params["sandboxed_container"](mode=mode)
    await driver.start("sandbox-test")
    assert await driver.status("sandbox-test") == MachineStatus.RUNNING
    # not the host kernel: a Kata guest kernel, or the version the gVisor Sentry reports
    assert kernel_seen_by(sandboxed_container) != docker.from_env().info()["KernelVersion"]
    await driver.suspend("sandbox-test")
    assert await driver.status("sandbox-test") == asleep
    await driver.resume("sandbox-test")
    assert await driver.status("sandbox-test") == MachineStatus.RUNNING
