from pathlib import Path

from mhg.config import NOUS, RELAY, derive_secret, load_settings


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
