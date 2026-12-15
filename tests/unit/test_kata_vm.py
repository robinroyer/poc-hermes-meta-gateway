import docker
import pytest

from mhg.machines.base import MachineStatus
from mhg.machines.docker import container_name
from mhg.machines.kata import KATA_RUNTIME, KataDriver

pytestmark = pytest.mark.kata


@pytest.fixture
def alpine_vm():
    client = docker.from_env()
    name = container_name("kata-test")
    for old in client.containers.list(all=True, filters={"name": f"^{name}$"}):
        old.remove(force=True)
    client.images.pull("alpine", tag="3.20")  # containers.create does not pull
    container = client.containers.create("alpine:3.20", ["sleep", "3600"], name=name,
                                         runtime=KATA_RUNTIME)
    yield container
    container.remove(force=True)


def guest_kernel(container) -> str:
    return container.exec_run(["uname", "-r"]).output.decode().strip()


@pytest.mark.parametrize("mode, asleep", [("pause", MachineStatus.SUSPENDED), ("stop", MachineStatus.STOPPED)])
async def test_kata_driver_lifecycle_in_a_vm(alpine_vm, mode, asleep):
    driver = KataDriver(mode=mode)
    await driver.start("kata-test")
    assert await driver.status("kata-test") == MachineStatus.RUNNING
    assert guest_kernel(alpine_vm) != docker.from_env().info()["KernelVersion"]  # its own kernel
    await driver.suspend("kata-test")
    assert await driver.status("kata-test") == asleep
    await driver.resume("kata-test")
    assert await driver.status("kata-test") == MachineStatus.RUNNING
