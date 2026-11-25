from pathlib import Path

from mhg.config import NOUS, RELAY, Settings, derive_secret, load_settings


def test_load_settings_reads_agents_and_creates_master_key(tmp_path: Path):
    agents_file = tmp_path / "agents.yaml"
    agents_file.write_text("agents:\n  - {id: agent-a, bot_id: bot-a, owner: alice, api_port: 18641}\n")
    settings = load_settings(agents_file, tmp_path / "state")
    assert settings.agents[0].owner == "alice"
    assert (tmp_path / "state" / "master.key").stat().st_size == 32
    assert load_settings(agents_file, tmp_path / "state").master_key == settings.master_key


def test_secrets_are_distinct_per_agent_and_purpose():
    key = b"k" * 32
    assert derive_secret(key, "agent-a", RELAY) != derive_secret(key, "agent-b", RELAY)
    assert derive_secret(key, "agent-a", RELAY) != derive_secret(key, "agent-a", NOUS)
    assert derive_secret(key, "agent-a", RELAY) == derive_secret(key, "agent-a", RELAY)


def test_gateway_ports_come_from_the_optional_gateway_section(tmp_path: Path):
    agents = "agents:\n  - {id: agent-a, bot_id: bot-a, owner: alice, api_port: 18641}\n"
    with_section = tmp_path / "with.yaml"
    with_section.write_text(agents + "gateway:\n  http_port: 18080\n  https_port: 18443\n")
    without_section = tmp_path / "without.yaml"
    without_section.write_text(agents)

    configured = load_settings(with_section, tmp_path / "state")
    defaults = load_settings(without_section, tmp_path / "state")

    assert (configured.http_port, configured.https_port) == (18080, 18443)
    assert (defaults.http_port, defaults.https_port) == (8080, 8443)


def test_the_cron_catalogue_lives_in_the_state_dir(tmp_path: Path):
    settings = Settings(agents=(), master_key=b"m", state_dir=tmp_path)
    assert settings.chronos_store == tmp_path / "chronos.json"


def test_dashboard_port_is_optional_per_agent(tmp_path: Path):
    agents_file = tmp_path / "agents.yaml"
    agents_file.write_text(
        "agents:\n"
        "  - {id: agent-a, bot_id: bot-a, owner: alice, api_port: 18641, dashboard_port: 19641}\n"
        "  - {id: agent-b, bot_id: bot-b, owner: bob, api_port: 18642}\n")
    a, b = load_settings(agents_file, tmp_path / "state").agents
    assert (a.dashboard_port, b.dashboard_port) == (19641, None)


def test_minimum_uptime_defaults_to_ten_minutes_and_is_configurable(tmp_path: Path):
    agents = "agents:\n  - {id: agent-a, bot_id: bot-a, owner: alice, api_port: 18641}\n"
    default_file = tmp_path / "default.yaml"
    default_file.write_text(agents)
    custom_file = tmp_path / "custom.yaml"
    custom_file.write_text(agents + "gateway:\n  min_uptime_minutes: 2.5\n")
    assert load_settings(default_file, tmp_path / "state").min_uptime_minutes == 10
    assert load_settings(custom_file, tmp_path / "state").min_uptime_minutes == 2.5
