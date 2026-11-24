"""End-to-end: 3 real Hermes containers behind the meta gateway. Slow (~6 min).

Black-box: starts the gateway (`python -m mhg.app`) and the fleet, then drives the HTTP APIs
only. The scenarios run in order and share one fleet."""

from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from functools import cache
from pathlib import Path

import pytest

from mhg.config import load_settings

pytestmark = pytest.mark.e2e
ROOT = Path(__file__).resolve().parents[2]
STATE_DIR = ROOT / ".mhg"
GATEWAY_LOG = STATE_DIR / "e2e-gateway.log"
# A wake less than ~60 s after a pause still waits for the rest of Hermes' relay re-dial
# hold (README, "Scale-to-zero and docker pause"). Latency scenarios let it expire first.
REDIAL_HOLD_S = 60


@cache
def api_base() -> str:
    return f"http://localhost:{load_settings(ROOT / 'agents.yaml', STATE_DIR).http_port}"


def call(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(api_base() + path, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read())


def agents() -> dict[str, dict]:
    return {a["id"]: a for a in call("GET", "/api/admin/state")[1]["agents"]}


def crons() -> list[dict]:
    return call("GET", "/api/admin/state")[1]["crons"]


def events_since(agent_id: str, since: float, kind: str) -> list[dict]:
    """Newest first, as served by the admin API."""
    return [e for e in call("GET", "/api/admin/state")[1]["events"]
            if e["agent_id"] == agent_id and e["kind"] == kind and e["at"] >= since]


def wake_events(agent_id: str, since: float) -> list[dict]:
    return events_since(agent_id, since, "wake")


def suspended_at(agent_id: str) -> float:
    assert agents()[agent_id]["state"] == "suspended"
    return next(e["at"] for e in events_since(agent_id, 0, "state") if e["detail"].endswith("(idle)"))


def let_redial_hold_expire(agent_id: str) -> float:
    """Wait until the agent has been paused longer than Hermes' re-dial hold; return the pause age."""
    time.sleep(max(0.0, REDIAL_HOLD_S + 5 - (time.time() - suspended_at(agent_id))))
    return time.time() - suspended_at(agent_id)


def send(bot_id: str, user_id: str, text: str) -> int:
    return call("POST", "/api/channel/messages",
                {"bot_id": bot_id, "user_id": user_id, "text": text})[0]


def chat(bot_id: str, user_id: str) -> list[dict]:
    return call("GET", f"/api/channel/transcript?bot_id={bot_id}&user_id={user_id}")[1]["messages"]


def replies(bot_id: str, user_id: str) -> list[dict]:
    return [m for m in chat(bot_id, user_id) if m["sender"] == "agent"]


def wait_until(predicate, timeout_s: float, what: str):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if result := predicate():
            return result
        time.sleep(1)
    pytest.fail(f"timeout after {timeout_s}s waiting for {what}; agents={agents()}")


def gateway_answers() -> bool:
    try:
        return call("GET", "/api/admin/state")[0] == 200
    except (urllib.error.URLError, ConnectionError):
        return False


def stop_gateway(gateway: subprocess.Popen) -> None:
    gateway.terminate()
    try:
        gateway.wait(timeout=10)
    except subprocess.TimeoutExpired:
        gateway.kill()
        gateway.wait()


def start_gateway(log) -> subprocess.Popen:
    if gateway_answers():
        pytest.fail(f"something already answers on {api_base()}; stop it first")
    gateway = subprocess.Popen([sys.executable, "-m", "mhg.app"], cwd=ROOT,
                               stdout=log, stderr=subprocess.STDOUT)
    deadline = time.time() + 30
    while not gateway_answers():
        if gateway.poll() is not None or time.time() > deadline:
            stop_gateway(gateway)
            pytest.fail(f"meta gateway did not come up, see {GATEWAY_LOG}")
        time.sleep(0.5)
    return gateway


@pytest.fixture(scope="module")
def fleet():
    STATE_DIR.mkdir(exist_ok=True)
    with GATEWAY_LOG.open("w") as log:
        gateway = None
        try:
            gateway = start_gateway(log)
            subprocess.run([sys.executable, "scripts/fleet.py", "up", "--idle-minutes", "0.5"],
                           cwd=ROOT, check=True)
            yield
        finally:
            subprocess.run([sys.executable, "scripts/fleet.py", "down"], cwd=ROOT, check=False)
            if gateway is not None:
                stop_gateway(gateway)


def test_1_all_agents_connect(fleet):
    wait_until(lambda: all(a["state"] == "running" and a["connected"] for a in agents().values()),
               240, "3 agents running")


def test_2_idle_agents_suspend_themselves(fleet):
    wait_until(lambda: all(a["state"] == "suspended" and a["machine"] == "suspended"
                           for a in agents().values()), 300, "3 agents suspended")
    for agent_id in agents():
        transitions = [e["detail"] for e in events_since(agent_id, 0, "state")]
        assert any(d.endswith("draining (going_idle)") for d in transitions), transitions
        assert any(d.endswith("suspended (idle)") for d in transitions), transitions


def test_3_foreign_user_is_refused_without_wake(fleet):
    since = time.time()
    assert send("bot-a", "bob", "intrus") == 403
    time.sleep(3)
    agent_a = agents()["agent-a"]
    assert agent_a["state"] == "suspended" and agent_a["machine"] == "suspended"
    assert not wake_events("agent-a", since)
    assert not replies("bot-a", "bob")


def test_4_message_wakes_only_its_agent_and_is_delivered_once(fleet):
    paused_for = let_redial_hold_expire("agent-a")
    since = time.time()
    assert send("bot-a", "alice", "bonjour") == 202
    wait_until(lambda: replies("bot-a", "alice"), 180, "agent-a reply")
    time.sleep(5)  # room for a duplicate delivery to show up

    messages = chat("bot-a", "alice")
    assert [(m["sender"], m["text"]) for m in messages] == [
        ("user", "bonjour"), ("agent", "[agent-a] reçu : bonjour")]
    wakes = wake_events("agent-a", since)
    assert len(wakes) == 1, wakes
    wake, handshake = wakes[0], events_since("agent-a", since, "relay.connected")[-1]
    print(f"\nwake latency after a {paused_for:.0f}s pause: "
          f"wake → relay handshake {handshake['at'] - wake['at']:.2f}s, "
          f"message → reply {messages[1]['at'] - messages[0]['at']:.2f}s")
    assert len(events_since("agent-a", since, "relay.drained")) == 1
    assert not wake_events("agent-b", since) and not wake_events("agent-c", since)
    assert agents()["agent-b"]["state"] == "suspended" and agents()["agent-c"]["state"] == "suspended"


def test_5_cron_wakes_only_its_agent_and_delivers(fleet):
    subprocess.run([sys.executable, "scripts/cron_demo.py", "agent-c", "--schedule", "every 3m"],
                   cwd=ROOT, check=True)
    armed = wait_until(lambda: [c for c in crons() if c["agent_id"] == "agent-c"], 60,
                       "cron armed on agent-c")
    wait_until(lambda: agents()["agent-c"]["state"] == "suspended", 300, "agent-c asleep before fire")
    since = time.time()
    before = len(replies("bot-c", "carol"))
    wait_until(lambda: len(replies("bot-c", "carol")) > before, 400, "cron output for carol")
    time.sleep(5)  # room for a duplicate delivery to show up

    delivered = [m["text"] for m in replies("bot-c", "carol")[before:]]
    assert len(delivered) == 1, delivered
    assert "Cronjob Response: bonjour-carol" in delivered[0]
    assert "[agent-c] reçu : Dis bonjour à carol" in delivered[0]
    job_id = armed[0]["job_id"]
    assert any(e["detail"] == f"{job_id} → 202" for e in events_since("agent-c", since, "cron.fired"))
    assert [e["detail"] for e in wake_events("agent-c", since)] == [f"cron {job_id}"]
    assert not wake_events("agent-a", since) and not wake_events("agent-b", since)
