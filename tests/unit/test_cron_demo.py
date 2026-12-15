import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from cron_demo import cron_create_command
from mhg.config import AgentConfig


def test_cron_is_created_as_the_remapped_hermes_user_and_delivered_to_the_owner():
    agent = AgentConfig("agent-c", "bot-c", "carol", 18643)

    command = cron_create_command(agent, "every 3m")

    assert command == [
        "docker", "exec", "-u", f"{os.getuid()}:{os.getgid()}", "mhg-agent-c", "hermes", "cron", "create",
        "every 3m", "Dis bonjour à carol",
        "--name", "bonjour-carol", "--deliver", "telegram:carol",
    ]
