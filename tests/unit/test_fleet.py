import json
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import fleet
from fleet import agent_env, render_home
from mhg.config import NOUS, RELAY, WAKE, AgentConfig, Settings


def test_render_home_and_env(tmp_path):
    agent = AgentConfig("agent-a", "bot-a", "alice", 18641)
    settings = Settings(agents=(agent,), master_key=b"m" * 32, state_dir=tmp_path,
                        http_port=18080, https_port=18443)
    home = render_home(settings, agent, idle_minutes=0.5)
    config = yaml.safe_load((home / "config.yaml").read_text())
    assert config["model"]["default"] == "agent-a"
    assert config["model"]["base_url"] == "http://127.0.0.1:18000/v1"
    assert config["cron"]["chronos"]["expected_audience"] == "agent:agent-a"
    assert config["cron"]["chronos"]["portal_url"] == "http://host.docker.internal:18080"
    auth = json.loads((home / "auth.json").read_text())
    assert auth["providers"]["nous"]["access_token"] == settings.secret("agent-a", NOUS)
    env = agent_env(settings, agent)
    assert env["GATEWAY_RELAY_SECRET"] == settings.secret("agent-a", RELAY)
    assert env["GATEWAY_RELAY_URL"] == "http://host.docker.internal:18080"
    assert (env["API_SERVER_HOST"], env["API_SERVER_PORT"]) == ("127.0.0.1", "18641")
    assert env["GATEWAY_RELAY_SLEEP_URL"].startswith(
        "https://host.docker.internal:18443/sleep/agent-a?token=")
    assert settings.secret("agent-a", WAKE) in env["GATEWAY_RELAY_WAKE_URL"]
    assert env["TELEGRAM_HOME_CHANNEL"] == "alice"
    assert json.loads(env["GATEWAY_RELAY_BOT_IDS"]) == {"telegram": {"botId": "bot-a"}}


def test_down_removes_the_homes_and_the_cron_catalogue_that_lists_their_jobs(tmp_path, monkeypatch):
    settings = Settings(agents=(AgentConfig("agent-a", "bot-a", "alice", 18641),),
                        master_key=b"m" * 32, state_dir=tmp_path)
    (tmp_path / "agents" / "agent-a").mkdir(parents=True)
    settings.chronos_store.write_text("[]")
    monkeypatch.setattr(fleet, "_remove", lambda client, name: None)
    monkeypatch.setattr(fleet.docker, "from_env", lambda: None)
    fleet.down(settings)
    assert not settings.chronos_store.exists() and not (tmp_path / "agents").exists()
    fleet.down(settings)  # nothing left to delete is not an error
