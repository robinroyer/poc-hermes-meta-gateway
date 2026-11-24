import docker
import pytest

from mhg.machines.base import MachineStatus
from mhg.machines.docker import DockerDriver, container_name

pytestmark = pytest.mark.docker


@pytest.fixture
def alpine():
    client = docker.from_env()
    name = container_name("driver-test")
    for old in client.containers.list(all=True, filters={"name": f"^{name}$"}):
        old.remove(force=True)
    container = client.containers.create("alpine:3.20", ["sleep", "3600"], name=name)
    yield "driver-test"
    container.remove(force=True)


@pytest.mark.parametrize("mode, asleep", [("pause", MachineStatus.SUSPENDED), ("stop", MachineStatus.STOPPED)])
async def test_docker_driver_lifecycle(alpine, mode, asleep):
    driver = DockerDriver(mode=mode)
    assert await driver.status(alpine) == MachineStatus.STOPPED
    await driver.start(alpine)
    assert await driver.status(alpine) == MachineStatus.RUNNING
    await driver.suspend(alpine)
    assert await driver.status(alpine) == asleep
    await driver.resume(alpine)
    assert await driver.status(alpine) == MachineStatus.RUNNING


async def test_unknown_container_is_absent():
    assert await DockerDriver().status("does-not-exist") == MachineStatus.ABSENT
