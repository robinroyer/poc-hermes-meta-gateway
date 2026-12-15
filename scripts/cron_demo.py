"""Create a demo cron on one agent: wake it, then register the job through Hermes' CLI.

The job asks the agent to greet its owner and delivers the result to the owner's chat."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
import urllib.request
from pathlib import Path

from mhg.config import AgentConfig, load_settings
from mhg.machines.docker import container_name

ROOT = Path(__file__).resolve().parents[1]


def _call(api: str, method: str, path: str) -> dict:
    request = urllib.request.Request(api + path, method=method,
                                     headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read())


def wake_and_wait_running(api: str, agent_id: str, timeout_s: float = 180) -> None:
    _call(api, "POST", f"/api/admin/agents/{agent_id}/wake")
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        agents = {a["id"]: a for a in _call(api, "GET", "/api/admin/state")["agents"]}
        if agents[agent_id]["state"] == "running":
            return
        time.sleep(1)
    raise TimeoutError(f"{agent_id} not running after {timeout_s}s")


def cron_create_command(agent: AgentConfig, schedule: str) -> list[str]:
    # As the hermes user, which fleet.py remaps to our ids (HERMES_UID/GID): the CLI writes into
    # the bind-mounted home, which must stay ours. Numeric ids, not the name: Docker resolves a
    # name in the image's /etc/passwd as seen from the host, where gVisor's sandbox never
    # writes the remapped one.
    return ["docker", "exec", "-u", f"{os.getuid()}:{os.getgid()}", container_name(agent.id),
            "hermes", "cron", "create", schedule, f"Dis bonjour à {agent.owner}",
            "--name", f"bonjour-{agent.owner}", "--deliver", f"telegram:{agent.owner}"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("agent_id")
    parser.add_argument("--schedule", default="every 3m")
    args = parser.parse_args()
    settings = load_settings(ROOT / "agents.yaml", ROOT / ".mhg")
    agent = next((a for a in settings.agents if a.id == args.agent_id), None)
    if agent is None:
        parser.error(f"unknown agent {args.agent_id}")
    wake_and_wait_running(f"http://localhost:{settings.http_port}", agent.id)
    subprocess.run(cron_create_command(agent, args.schedule), check=True)


if __name__ == "__main__":
    main()
