import json
import sys
from pathlib import Path

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import fleet
from fleet import agent_env, render_home
from mhg.config import DASHBOARD, NOUS, RELAY, WAKE, AgentConfig, Settings


def test_render_home_and_env(tmp_path):
    agent = AgentConfig("agent-a", "bot-a", "alice", 18641)
    settings = Settings(agents=(agent,), master_key=b"m" * 32, state_dir=tmp_path,
                        http_port=18080, https_port=18443)
    home = render_home(settings, agent, idle_minutes=0.5, model="agent-a")
    config = yaml.safe_load((home / "config.yaml").read_text())
    assert config["model"]["default"] == "agent-a"
    assert config["model"]["base_url"] == "http://host.docker.internal:18000/v1"
    assert config["cron"]["chronos"]["expected_audience"] == "agent:agent-a"
    assert config["cron"]["chronos"]["portal_url"] == "http://host.docker.internal:18080"
    auth = json.loads((home / "auth.json").read_text())
    assert auth["providers"]["nous"]["access_token"] == settings.secret("agent-a", NOUS)
    env = agent_env(settings, agent)
    assert env["GATEWAY_RELAY_SECRET"] == settings.secret("agent-a", RELAY)
    assert env["GATEWAY_RELAY_URL"] == "http://host.docker.internal:18080"
    assert (env["API_SERVER_HOST"], env["API_SERVER_PORT"]) == ("0.0.0.0", "18641")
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
    monkeypatch.setattr(fleet, "_remove_network", lambda client, name: None)
    (tmp_path / "hostlink").mkdir()
    monkeypatch.setattr(fleet.docker, "from_env", lambda: None)
    fleet.down(settings)
    assert not settings.chronos_store.exists() and not (tmp_path / "agents").exists()
    assert not (tmp_path / "hostlink").exists()
    fleet.down(settings)  # nothing left to delete is not an error


def test_dashboard_is_enabled_only_when_a_port_is_declared(tmp_path):
    with_ui = AgentConfig("agent-a", "bot-a", "alice", 18641, dashboard_port=19641)
    without_ui = AgentConfig("agent-b", "bot-b", "bob", 18642)
    settings = Settings(agents=(with_ui, without_ui), master_key=b"m" * 32, state_dir=tmp_path)
    env = agent_env(settings, with_ui)
    assert (env["HERMES_DASHBOARD"], env["HERMES_DASHBOARD_HOST"], env["HERMES_DASHBOARD_PORT"]) == (
        "1", "0.0.0.0", "19641")  # inside the agent's own network; published on loopback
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


def test_the_dashboard_always_signs_in_with_a_per_agent_password(tmp_path):
    agent = AgentConfig("agent-a", "bot-a", "alice", 18641, dashboard_port=19641)
    settings = Settings(agents=(agent,), master_key=b"m" * 32, state_dir=tmp_path)
    env = agent_env(settings, agent)
    assert (env["API_SERVER_HOST"], env["HERMES_DASHBOARD_HOST"]) == ("0.0.0.0", "0.0.0.0")
    assert env["HERMES_DASHBOARD_BASIC_AUTH_USERNAME"] == "agent-a"
    assert env["HERMES_DASHBOARD_BASIC_AUTH_PASSWORD"] == settings.secret("agent-a", DASHBOARD)


def test_the_real_llm_hides_its_slots_from_the_agents(tmp_path):
    assert "--no-slots" in fleet.real_llm_run_args(tmp_path / "models")["command"]


@pytest.mark.parametrize("provider, runtime", [("docker", None), ("kata", "io.containerd.kata.v2"),
                                               ("gvisor", "runsc")])
def test_an_agent_sits_alone_on_its_network_publishes_its_ports_on_loopback_and_reaches_the_host_via_the_hostlink(
        tmp_path, provider, runtime):
    agent = AgentConfig("agent-a", "bot-a", "alice", 18641, dashboard_port=19641)
    settings = Settings(agents=(agent,), master_key=b"m" * 32, state_dir=tmp_path)
    placement = fleet.agent_placement(settings, agent, "172.30.0.2", fleet.AGENT_RUNTIMES[provider])
    assert placement.pop("runtime", None) == runtime  # None: Docker's default runtime
    assert "network_mode" not in placement  # never the host network
    assert placement == {
        "network": "mhg-net-agent-a",
        "cap_drop": ["NET_RAW"],
        "extra_hosts": {"host.docker.internal": "172.30.0.2"},
        "ports": {"18641/tcp": ("127.0.0.1", 18641), "19641/tcp": ("127.0.0.1", 19641)},
    }


def test_the_hostlink_carries_the_gateway_agent_and_llm_ports_from_the_agents_networks_to_the_host(tmp_path):
    agents = (AgentConfig("agent-a", "bot-a", "alice", 18641), AgentConfig("agent-b", "bot-b", "bob", 18642))
    settings = Settings(agents=agents, master_key=b"m" * 32, state_dir=tmp_path,
                        http_port=18080, https_port=18443, ui_port=18090)  # 18090 never carried
    host_side = fleet.hostlink_run_args(settings, "host")
    bridge_side = fleet.hostlink_run_args(settings, "bridge")
    assert host_side["command"] == ["python", "/hostlink.py", "host", "/links", "18080", "18443", "18000"]
    assert host_side["network_mode"] == "host" and bridge_side["network"] == "mhg-net-agent-a"
    assert bridge_side["sysctls"] == {"net.ipv4.ip_forward": "0"}  # a relay, never a router
    assert host_side["volumes"] == bridge_side["volumes"]  # both halves share the socket directory
    assert host_side["volumes"][str((tmp_path / "hostlink").resolve())] == {"bind": "/links", "mode": "rw"}
