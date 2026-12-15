"""Agent declarations and per-agent secrets derived from one master key."""

from __future__ import annotations

import hashlib
import hmac
import secrets
from dataclasses import dataclass
from pathlib import Path

import yaml

RELAY = "relay"  # relay WS upgrade secret
NOUS = "nous"  # fake Nous access token, identifies the agent on the NAS API
WAKE = "wake"  # token in the sleep/wake URLs
API = "api"  # Hermes API_SERVER_KEY
DASHBOARD = "dashboard"  # Hermes web UI password, required off loopback (Kata VMs)
LOGIN = "login"  # a human user's password for the channel and admin UI


@dataclass(frozen=True)
class AgentConfig:
    id: str
    bot_id: str
    owner: str
    api_port: int
    dashboard_port: int | None = None  # Hermes web UI on 127.0.0.1, exposed from the admin


@dataclass(frozen=True)
class Settings:
    agents: tuple[AgentConfig, ...]
    master_key: bytes
    state_dir: Path
    public_host: str = "host.docker.internal"
    http_port: int = 8080  # agents: relay, Chronos NAS, JWKS
    https_port: int = 8443  # agents: sleep/wake
    ui_port: int = 8090  # humans: sign-in, channel, admin; never reachable from the agents' network
    min_uptime_minutes: float = 10.0  # a powered-on machine is never suspended sooner

    def secret(self, agent_id: str, purpose: str) -> str:
        return derive_secret(self.master_key, agent_id, purpose)

    @property
    def portal_url(self) -> str:
        return f"http://{self.public_host}:{self.http_port}"

    @property
    def chronos_store(self) -> Path:
        return self.state_dir / "chronos.json"


def derive_secret(master_key: bytes, agent_id: str, purpose: str) -> str:
    return hmac.new(master_key, f"{purpose}:{agent_id}".encode(), hashlib.sha256).hexdigest()


def load_settings(agents_file: Path, state_dir: Path) -> Settings:
    raw = yaml.safe_load(agents_file.read_text())
    agents = tuple(AgentConfig(**entry) for entry in raw["agents"])
    gateway = raw.get("gateway") or {}
    return Settings(
        agents=agents,
        master_key=_master_key(state_dir),
        state_dir=state_dir,
        http_port=gateway.get("http_port", Settings.http_port),
        https_port=gateway.get("https_port", Settings.https_port),
        ui_port=gateway.get("ui_port", Settings.ui_port),
        min_uptime_minutes=gateway.get("min_uptime_minutes", Settings.min_uptime_minutes),
    )


def _master_key(state_dir: Path) -> bytes:
    state_dir.mkdir(parents=True, exist_ok=True)
    key_file = state_dir / "master.key"
    if not key_file.exists():
        key_file.write_bytes(secrets.token_bytes(32))
        key_file.chmod(0o600)
    return key_file.read_bytes()
