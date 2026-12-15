from types import SimpleNamespace

import pytest

from mhg.machines.base import MachineError
from mhg.machines.kata import KATA_RUNTIME, KataDriver


class FakeContainer:
    def __init__(self, runtime: str) -> None:
        self.attrs = {"HostConfig": {"Runtime": runtime}}
        self.calls: list[str] = []

    def start(self) -> None:
        self.calls.append("start")

    def pause(self) -> None:
        self.calls.append("pause")

    def unpause(self) -> None:
        self.calls.append("unpause")


def client_for(container: FakeContainer) -> SimpleNamespace:
    return SimpleNamespace(containers=SimpleNamespace(get=lambda name: container))


def driver_for(container: FakeContainer) -> KataDriver:
    return KataDriver(client=client_for(container))


async def test_drives_a_container_on_the_kata_runtime():
    container = FakeContainer(KATA_RUNTIME)
    driver = driver_for(container)
    await driver.start("agent-a")
    await driver.suspend("agent-a")
    await driver.resume("agent-a")
    assert container.calls == ["start", "pause", "unpause"]


async def test_refuses_a_container_that_is_not_a_kata_vm():
    container = FakeContainer("runc")
    with pytest.raises(MachineError, match="mhg-agent-a runs on runc, not on Kata"):
        await driver_for(container).start("agent-a")
    assert container.calls == []
