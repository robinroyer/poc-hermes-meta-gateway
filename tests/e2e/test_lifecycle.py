"""End-to-end: 3 real Hermes containers behind the meta gateway. Slow (~12 min).

Black-box: starts the gateway (`python -m mhg.app`) and the fleet, then drives the HTTP APIs
only. The scenarios run in order and share one fleet. MHG_PROVIDER=kata runs the agents in
Kata VMs instead of plain containers."""

from __future__ import annotations

import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from functools import cache
from pathlib import Path

import docker
import pytest

from mhg.auth import ADMIN
from mhg.config import load_settings
from mhg.machines.docker import container_name
from mhg.ui_client import UiSession

pytestmark = pytest.mark.e2e
ROOT = Path(__file__).resolve().parents[2]
STATE_DIR = ROOT / ".mhg"
GATEWAY_LOG = STATE_DIR / "e2e-gateway.log"
PROVIDER = os.environ.get("MHG_PROVIDER", "docker")
# A wake less than ~60 s after a pause still waits for the rest of Hermes' relay re-dial
# hold (README, "Scale-to-zero and docker pause"). Latency scenarios let it expire first.
REDIAL_HOLD_S = 60


@cache
def settings():
    return load_settings(ROOT / "agents.yaml", STATE_DIR)


def ui_base() -> str:
    return f"http://localhost:{settings().ui_port}"


def forget_cron_catalogue() -> None:
    """The catalogue lists jobs of the agents' homes that fleet.py down deletes, so every
    run starts and ends without one (the gateway may rewrite it until it is stopped)."""
    settings().chronos_store.unlink(missing_ok=True)


@cache
def session(user: str) -> UiSession:
    return UiSession.signed_in(settings(), user)


def call(method: str, path: str, body: dict | None = None, user: str = ADMIN) -> tuple[int, dict]:
    """A UI API call in the signed-in session of `user` (the admin by default)."""
    return session(user).call(method, path, body)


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
    return call("POST", "/api/channel/messages", {"bot_id": bot_id, "text": text}, user=user_id)[0]


def chat(bot_id: str, user_id: str) -> list[dict]:
    return call("GET", f"/api/channel/transcript?bot_id={bot_id}", user=user_id)[1]["messages"]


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
        urllib.request.urlopen(ui_base() + "/login", timeout=5).close()
        return True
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
        pytest.fail(f"something already answers on {ui_base()}; stop it first")
    gateway = subprocess.Popen([sys.executable, "-m", "mhg.app", "--min-uptime-minutes", "0",
                                "--provider", PROVIDER], cwd=ROOT,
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
    forget_cron_catalogue()
    with GATEWAY_LOG.open("w") as log:
        gateway = None
        try:
            gateway = start_gateway(log)
            subprocess.run([sys.executable, "scripts/fleet.py", "up", "--idle-minutes", "0.5", "--llm", "fake",
                            "--provider", PROVIDER], cwd=ROOT, check=True)
            yield
        finally:
            subprocess.run([sys.executable, "scripts/fleet.py", "down"], cwd=ROOT, check=False)
            if gateway is not None:
                stop_gateway(gateway)
            forget_cron_catalogue()


def test_1_all_agents_connect(fleet):
    wait_until(lambda: all(a["state"] == "running" and a["connected"] for a in agents().values()),
               240, "3 agents running")


def test_1b_the_agents_port_serves_no_human_route(fleet):
    for path in ("/api/admin/state", "/api/channel/transcript?bot_id=bot-a&user_id=alice", "/admin"):
        with pytest.raises(urllib.error.HTTPError) as refused:
            urllib.request.urlopen(f"http://localhost:{settings().http_port}{path}", timeout=5)
        assert refused.value.code == 404


PROBE = """
import socket, sys
try:
    socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=1).close()
    print("connected")
except OSError:
    print("unreachable")
"""


def can_connect_from(agent_id: str, host: str, port: int) -> bool:
    """Whether a TCP connection from inside the agent's machine succeeds. Fails the test when
    the probe itself does not run (a paused agent, say), so a refusal is never assumed."""
    result = subprocess.run(["docker", "exec", container_name(agent_id), "python3", "-c", PROBE,
                             host, str(port)], capture_output=True, text=True, check=False)
    outcome = result.stdout.strip()
    assert outcome in ("connected", "unreachable"), f"probe did not run in {agent_id}: {result.stderr}"
    return outcome == "connected"


def own_network(agent_id: str) -> dict:
    networks = docker.from_env().containers.get(container_name(agent_id)).attrs["NetworkSettings"]["Networks"]
    return networks[f"mhg-net-{agent_id}"]


def wake_and_wait_running(*agent_ids: str) -> None:
    for agent_id in agent_ids:
        call("POST", f"/api/admin/agents/{agent_id}/wake", {})
    wait_until(lambda: all(agents()[a]["state"] == "running" for a in agent_ids), 120, f"{agent_ids} running")


def test_1c_an_agent_reaches_the_gateway_but_no_other_agent(fleet):
    s = settings()
    agent_b = next(a for a in s.agents if a.id == "agent-b")
    wake_and_wait_running("agent-a", "agent-b")  # the probes run inside them: keep them unpaused
    assert can_connect_from("agent-a", s.public_host, s.http_port)
    assert can_connect_from("agent-a", s.public_host, s.https_port)
    for port in (agent_b.api_port, agent_b.dashboard_port):  # agent-b does listen on them
        assert can_connect_from("agent-b", "localhost", port)
    assert not can_connect_from("agent-a", s.public_host, s.ui_port)  # the hostlink never carries it
    for port in (agent_b.api_port, agent_b.dashboard_port):
        assert not can_connect_from("agent-a", own_network("agent-b")["IPAddress"], port)
    # no way around the hostlink: the gateway is not reachable on the host side of the bridge
    assert not can_connect_from("agent-a", own_network("agent-a")["Gateway"], s.http_port)


def test_2_idle_agents_suspend_themselves(fleet):
    wait_until(lambda: all(a["state"] == "suspended" and a["machine"] == "suspended"
                           for a in agents().values()), 300, "3 agents suspended")
    for agent_id in agents():
        transitions = [e["detail"] for e in events_since(agent_id, 0, "state")]
        assert any(d.endswith("draining (going_idle)") for d in transitions), transitions
        assert any(d.endswith("suspended (idle)") for d in transitions), transitions
        assert events_since(agent_id, 0, "idle.going_idle")
        sleeps = [e["detail"] for e in events_since(agent_id, 0, "idle.sleep")]
        assert "accepted (machine suspended)" in sleeps, sleeps


def test_3_foreign_user_is_refused_without_wake(fleet):
    since = time.time()
    assert send("bot-a", "bob", "intrus") == 403
    time.sleep(3)
    agent_a = agents()["agent-a"]
    assert agent_a["state"] == "suspended" and agent_a["machine"] == "suspended"
    assert not wake_events("agent-a", since)
    assert [e["detail"] for e in events_since("agent-a", since, "channel.rejected")] == [
        "bob is not the owner of bot-a (message)"]
    assert call("GET", "/api/channel/transcript?bot_id=bot-a", user="bob")[0] == 403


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


CRON_NAME = "e2e-rappel-carol"
CRON_PROMPT = "Rappel e2e pour carol"
# Waiting past the next fire of a deleted job proves it never fires again; skip it if far away.
MAX_NO_FIRE_WAIT_S = 240


def channel_crons(user_id: str) -> tuple[int, dict]:
    return call("GET", "/api/channel/crons?bot_id=bot-c", user=user_id)


def add_cron(user_id: str) -> tuple[int, dict]:
    return call("POST", "/api/channel/crons", {"bot_id": "bot-c", "name": CRON_NAME,
                                               "schedule": "every 3m", "prompt": CRON_PROMPT},
                user=user_id)


def delete_cron(job_id: str) -> tuple[int, dict]:
    return call("DELETE", f"/api/channel/crons/{job_id}?bot_id=bot-c", user="carol")


def admin_cron(job_id: str) -> dict | None:
    return next((c for c in crons() if c["job_id"] == job_id), None)


def metadata(cron: dict) -> dict:
    return {key: cron[key] for key in ("job_id", "name", "schedule", "prompt", "deliver")}


def cron_outputs() -> list[str]:
    return [m["text"] for m in replies("bot-c", "carol")
            if f"Cronjob Response: {CRON_NAME}" in m["text"]]


def details(agent_id: str, since: float, kind: str) -> list[str]:
    return [e["detail"] for e in events_since(agent_id, since, kind)]


def test_6_owner_manages_crons_from_the_channel(fleet):
    # test_5's job fires every 3 min and would blur which job woke agent-c: carol deletes it
    # from the channel. It was created with the Hermes CLI, so the gateway only knows its name
    # through metadata enrichment on provision.
    for leftover in [c["job_id"] for c in crons() if c["agent_id"] == "agent-c"]:
        wait_until(lambda job=leftover: (admin_cron(job) or {}).get("name") == "bonjour-carol",
                   60, "test_5 cron metadata")
        assert delete_cron(leftover) == (200, {"deleted": leftover})
    since = time.time()

    # carol adds a cron through the channel (agent-c is woken if needed, Hermes creates it).
    status, body = add_cron("carol")
    assert status == 201, body
    added = body["cron"]
    job_id = added["job_id"]
    assert (added["name"], added["prompt"], added["deliver"]) == (
        CRON_NAME, CRON_PROMPT, "telegram:carol") and added["schedule"], added
    armed = wait_until(lambda: admin_cron(job_id), 60, "cron provisioned on agent-c")
    assert (armed["agent_id"], armed["owner"], armed["bot_id"]) == ("agent-c", "carol", "bot-c")
    assert metadata(armed) == metadata(added) and armed["fire_at"]
    status, body = channel_crons("carol")
    assert status == 200 and [metadata(c) for c in body["crons"]] == [metadata(added)], body
    assert details("agent-c", since, "channel.cron.add") == [
        f"carol added {CRON_NAME} ({added['schedule']}) → {job_id}"]

    # While agent-c sleeps: bob is refused, and carol's listing serves the gateway's catalogue.
    # Neither wakes it.
    wait_until(lambda: agents()["agent-c"]["state"] == "suspended", 300, "agent-c asleep")
    fire_at = datetime.fromisoformat(armed["fire_at"]).timestamp()
    assert time.time() < fire_at - 5, "agent-c fell asleep too late to observe it before the fire"
    asleep_since = time.time()
    assert channel_crons("bob")[0] == 403
    assert add_cron("bob")[0] == 403
    status, body = channel_crons("carol")
    assert status == 200 and body["crons"] == [{key: armed[key] for key in body["crons"][0]}], body
    time.sleep(3)
    agent_c = agents()["agent-c"]
    assert agent_c["state"] == "suspended" and agent_c["machine"] == "suspended"
    assert not wake_events("agent-c", asleep_since)
    assert sorted(details("agent-c", asleep_since, "channel.rejected")) == [
        "bob is not the owner of bot-c (cron.add)", "bob is not the owner of bot-c (cron.list)"]

    # At fire time only agent-c wakes and carol receives the output exactly once; the job keeps
    # its metadata once Hermes provisions the next occurrence.
    wait_until(cron_outputs, fire_at - time.time() + 180, "cron output for carol")
    time.sleep(5)  # room for a duplicate delivery to show up
    outputs = cron_outputs()
    assert len(outputs) == 1, outputs
    assert f"[agent-c] reçu : {CRON_PROMPT}" in outputs[0]
    assert details("agent-c", asleep_since, "wake") == [f"cron {job_id}"]
    rearmed = wait_until(lambda: (c := admin_cron(job_id)) and c["fire_at"] != armed["fire_at"]
                         and c, 60, "next occurrence provisioned")
    assert metadata(rearmed) == metadata(added)
    assert rearmed["last_fire_at"] == armed["fire_at"]
    assert rearmed["last_status"].startswith("accepted"), rearmed

    # carol deletes it: gone from both listings and it never fires again.
    assert delete_cron(job_id) == (200, {"deleted": job_id})
    deleted_at = time.time()
    assert job_id not in {c["job_id"] for c in channel_crons("carol")[1]["crons"]}
    assert admin_cron(job_id) is None
    assert details("agent-c", since, "channel.cron.delete") == [f"carol deleted {job_id}"]
    no_fire_until = datetime.fromisoformat(rearmed["fire_at"]).timestamp() + 30
    if no_fire_until - time.time() <= MAX_NO_FIRE_WAIT_S:
        time.sleep(max(0.0, no_fire_until - time.time()))
    else:
        print(f"\nnext fire of the deleted job too far away ({rearmed['fire_at']}), not waited for")
    assert cron_outputs() == outputs
    assert not [d for d in details("agent-c", deleted_at, "cron.fire") if job_id in d]
    assert not wake_events("agent-c", deleted_at)
    assert not wake_events("agent-a", since) and not wake_events("agent-b", since)
