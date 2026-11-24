import pytest

from mhg.machines.base import MachineError, MachineStatus
from mhg.machines.fake import FakeDriver


async def test_fake_driver_tracks_status_and_calls():
    driver = FakeDriver({"agent-a": MachineStatus.STOPPED})
    await driver.start("agent-a")
    assert await driver.status("agent-a") == MachineStatus.RUNNING
    await driver.suspend("agent-a")
    assert await driver.status("agent-a") == MachineStatus.SUSPENDED
    await driver.resume("agent-a")
    assert driver.calls == [("start", "agent-a"), ("suspend", "agent-a"), ("resume", "agent-a")]
    assert await driver.status("unknown") == MachineStatus.ABSENT


async def test_fake_driver_can_fail():
    driver = FakeDriver({"agent-a": MachineStatus.SUSPENDED})
    driver.fail_on.add("resume")
    with pytest.raises(MachineError):
        await driver.resume("agent-a")
