"""Start/stop the POC fleet: an LLM (real llama.cpp or fake) + one Hermes container per agent."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import urllib.request
from pathlib import Path
from string import Template

import docker
from docker.errors import NotFound

from mhg.config import API, NOUS, RELAY, WAKE, AgentConfig, Settings, load_settings
from mhg.machines.docker import container_name
from mhg.tls import ensure_tls

ROOT = Path(__file__).resolve().parents[1]
TEMPLATES = ROOT / "deploy" / "templates"
HERMES_IMAGE = "nousresearch/hermes-agent:v0.23.4"
LLM_PORT = 18000
FAKE_LLM_IMAGE = FAKE_LLM_NAME = "mhg-fake-llm"
# Real LLM: a tiny instruct model on CPU, chosen for speed over quality (Q4_K_M, ~0.4 GB). Qwen2.5
# 0.5B answers in a few seconds; its native 32k context is stretched to the >=64k Hermes requires
# with YaRN, as Qwen documents. Qwen2.5 1.5B (~1 GB) answers better, in French, ~3x slower.
REAL_LLM_NAME = "mhg-llm"
LLAMA_CPP_IMAGE = "ghcr.io/ggml-org/llama.cpp:server"
REAL_MODEL = "qwen2.5-0.5b"
MODEL_FILE = "Qwen2.5-0.5B-Instruct-Q4_K_M.gguf"
MODEL_URL = f"https://huggingface.co/bartowski/Qwen2.5-0.5B-Instruct-GGUF/resolve/main/{MODEL_FILE}"
CONTEXT_TOKENS = 65536  # per request (llama.cpp slot)
NATIVE_CONTEXT_TOKENS = 32768
PARALLEL_REQUESTS = 2  # a reply and a side call (or two agents) without waiting on each other
CA_BUNDLE_IN_CONTAINER = "/opt/mhg/ca-bundle.pem"
# Hermes runs on the host network: the host firewall drops bridge->host traffic to the
# gateway, while loopback is always allowed. host.docker.internal is pinned to loopback
# so URLs and the TLS certificate stay the same.
LOOPBACK = "127.0.0.1"


def model_name(llm: str, agent: AgentConfig) -> str:
    """The real LLM serves one model; the fake one echoes the model name, i.e. the agent id."""
    return REAL_MODEL if llm == "real" else agent.id


def render_home(settings: Settings, agent: AgentConfig, idle_minutes: float, model: str) -> Path:
    home = settings.state_dir / "agents" / agent.id
    home.mkdir(parents=True, exist_ok=True)
    values = {
        "agent_id": agent.id, "api_port": agent.api_port, "idle_minutes": idle_minutes, "model": model,
        "llm_url": f"http://{LOOPBACK}:{LLM_PORT}/v1",
        "portal_url": settings.portal_url, "nous_token": settings.secret(agent.id, NOUS),
    }
    for name in ("config.yaml", "auth.json"):
        text = Template((TEMPLATES / f"{name}.tmpl").read_text()).substitute(values)
        (home / name).write_text(text)
    return home


def agent_env(settings: Settings, agent: AgentConfig) -> dict[str, str]:
    https = f"https://{settings.public_host}:{settings.https_port}"
    wake_token = settings.secret(agent.id, WAKE)
    return {
        "GATEWAY_RELAY_URL": settings.portal_url,
        "GATEWAY_RELAY_ID": agent.id,
        "GATEWAY_RELAY_SECRET": settings.secret(agent.id, RELAY),
        "GATEWAY_RELAY_PLATFORMS": "telegram",
        "GATEWAY_RELAY_BOT_IDS": json.dumps({"telegram": {"botId": agent.bot_id}}),
        # The owner's DM is the home channel: cron results land there, no /sethome prompt.
        "TELEGRAM_HOME_CHANNEL": agent.owner,
        "HERMES_SCALE_TO_ZERO": "1",
        "GATEWAY_RELAY_SLEEP_URL": f"{https}/sleep/{agent.id}?token={wake_token}",
        "GATEWAY_RELAY_WAKE_URL": f"{https}/wake/{agent.id}?token={wake_token}",
        "API_SERVER_KEY": settings.secret(agent.id, API),
        "API_SERVER_HOST": LOOPBACK,
        "API_SERVER_PORT": str(agent.api_port),
        "SSL_CERT_FILE": CA_BUNDLE_IN_CONTAINER,
        # Hermes drops to its own user; remap it to ours so the bind-mounted home stays ours.
        "HERMES_UID": str(os.getuid()),
        "HERMES_GID": str(os.getgid()),
        **dashboard_env(agent),
    }


def dashboard_env(agent: AgentConfig) -> dict[str, str]:
    """Hermes' web UI, loopback-only: Hermes requires no sign-in on a loopback bind."""
    if agent.dashboard_port is None:
        return {}
    return {
        "HERMES_DASHBOARD": "1",
        "HERMES_DASHBOARD_HOST": LOOPBACK,
        "HERMES_DASHBOARD_PORT": str(agent.dashboard_port),
    }


def _remove(client, name: str) -> None:
    try:
        client.containers.get(name).remove(force=True)
    except NotFound:
        pass


def _start_fake_llm(client) -> None:
    client.images.build(path=str(ROOT / "fake_llm"), tag=FAKE_LLM_IMAGE, rm=True)
    client.containers.run(FAKE_LLM_IMAGE, name=FAKE_LLM_NAME, detach=True,
                          ports={"8000/tcp": (LOOPBACK, LLM_PORT)})


def real_llm_run_args(models_dir: Path) -> dict:
    threads = max(1, (os.cpu_count() or 2) - 2)
    return {
        "image": LLAMA_CPP_IMAGE,
        "command": ["-m", f"/models/{MODEL_FILE}", "--host", "0.0.0.0", "--port", "8000",
                    "-c", str(CONTEXT_TOKENS * PARALLEL_REQUESTS), "--parallel", str(PARALLEL_REQUESTS),
                    "--rope-scaling", "yarn",
                    "--rope-scale", str(CONTEXT_TOKENS // NATIVE_CONTEXT_TOKENS),
                    "--yarn-orig-ctx", str(NATIVE_CONTEXT_TOKENS),
                    "--jinja", "-t", str(threads), "--alias", REAL_MODEL],
        "ports": {"8000/tcp": (LOOPBACK, LLM_PORT)},
        "volumes": {str(models_dir.resolve()): {"bind": "/models", "mode": "ro"}},
    }


def _download_model(models_dir: Path) -> None:
    target = models_dir / MODEL_FILE
    if target.exists():
        return
    models_dir.mkdir(parents=True, exist_ok=True)
    print(f"downloading {MODEL_FILE} (~0.4 GB)...")
    partial = target.with_suffix(".part")
    urllib.request.urlretrieve(MODEL_URL, partial)
    partial.rename(target)


def _start_real_llm(client, settings: Settings) -> None:
    models_dir = settings.state_dir / "models"
    _download_model(models_dir)
    args = real_llm_run_args(models_dir)
    client.containers.run(args.pop("image"), args.pop("command"), name=REAL_LLM_NAME,
                          detach=True, **args)


def _start_agent(client, settings: Settings, agent: AgentConfig, idle_minutes: float,
                 ca_bundle: Path, llm: str) -> None:
    home = render_home(settings, agent, idle_minutes, model_name(llm, agent))
    name = container_name(agent.id)
    _remove(client, name)
    client.containers.run(
        HERMES_IMAGE, ["gateway", "run"], name=name, detach=True,
        network_mode="host", environment=agent_env(settings, agent),
        extra_hosts={settings.public_host: LOOPBACK},
        volumes={str(home.resolve()): {"bind": "/opt/data", "mode": "rw"},
                 str(ca_bundle.resolve()): {"bind": CA_BUNDLE_IN_CONTAINER, "mode": "ro"}},
    )
    print(f"started {name}")


def up(settings: Settings, idle_minutes: float, only: str | None, llm: str) -> None:
    client = docker.from_env()
    tls = ensure_tls(settings.state_dir)
    for name in (REAL_LLM_NAME, FAKE_LLM_NAME):  # one LLM at a time on LLM_PORT
        _remove(client, name)
    if llm == "real":
        _start_real_llm(client, settings)
    else:
        _start_fake_llm(client)
    for agent in settings.agents:
        if not only or agent.id == only:
            _start_agent(client, settings, agent, idle_minutes, tls.ca_bundle, llm)


def down(settings: Settings) -> None:
    client = docker.from_env()
    for name in [REAL_LLM_NAME, FAKE_LLM_NAME, *(container_name(a.id) for a in settings.agents)]:
        _remove(client, name)
    shutil.rmtree(settings.state_dir / "agents", ignore_errors=True)
    settings.chronos_store.unlink(missing_ok=True)  # it lists the jobs of the homes just removed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["up", "down"])
    parser.add_argument("--agents", type=Path, default=ROOT / "agents.yaml")
    parser.add_argument("--state-dir", type=Path, default=ROOT / ".mhg")
    parser.add_argument("--idle-minutes", type=float, default=0.5)
    parser.add_argument("--only", help="start a single agent")
    parser.add_argument("--llm", choices=["real", "fake"], default="real",
                        help="real: Qwen2.5 0.5B on llama.cpp (CPU); fake: deterministic echo for tests")
    args = parser.parse_args()
    settings = load_settings(args.agents, args.state_dir)
    if args.command == "up":
        up(settings, args.idle_minutes, args.only, args.llm)
    else:
        down(settings)


if __name__ == "__main__":
    main()
