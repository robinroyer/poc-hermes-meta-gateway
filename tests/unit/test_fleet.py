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
    home = render_home(settings, agent, idle_minutes=0.5, model="agent-a")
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


def test_dashboard_is_enabled_on_loopback_only_when_a_port_is_declared(tmp_path):
    with_ui = AgentConfig("agent-a", "bot-a", "alice", 18641, dashboard_port=19641)
    without_ui = AgentConfig("agent-b", "bot-b", "bob", 18642)
    settings = Settings(agents=(with_ui, without_ui), master_key=b"m" * 32, state_dir=tmp_path)
    env = agent_env(settings, with_ui)
    assert (env["HERMES_DASHBOARD"], env["HERMES_DASHBOARD_HOST"], env["HERMES_DASHBOARD_PORT"]) == (
        "1", "127.0.0.1", "19641")
    assert not any(key.startswith("HERMES_DASHBOARD") for key in agent_env(settings, without_ui))


def test_the_real_llm_serves_one_model_and_the_fake_one_echoes_each_agent_id():
    agent = AgentConfig("agent-a", "bot-a", "alice", 18641)
    assert fleet.model_name("real", agent) == "qwen2.5-0.5b"
    assert fleet.model_name("fake", agent) == "agent-a"


def test_the_real_llm_runs_llama_cpp_with_a_long_context_on_loopback(tmp_path):
    run = fleet.real_llm_run_args(tmp_path / "models")
    assert run["image"] == "ghcr.io/ggml-org/llama.cpp:server"
    command = run["command"]
    assert command[command.index("-m") + 1] == "/models/Qwen2.5-0.5B-Instruct-Q4_K_M.gguf"
    slots = int(command[command.index("--parallel") + 1])
    assert int(command[command.index("-c") + 1]) // slots >= 64000  # per request; Hermes refuses less
    assert "--jinja" in command  # chat template with tool calls
    assert run["ports"] == {"8000/tcp": ("127.0.0.1", 18000)}
    assert run["volumes"] == {str((tmp_path / "models").resolve()): {"bind": "/models", "mode": "ro"}}
