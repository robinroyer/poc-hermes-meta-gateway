# Meta Hermes Gateway POC — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Python process that fronts 3 real Hermes containers: it relays a stub channel, wakes the right (and only the right) agent on message or cron fire, and suspends agents when Hermes declares itself idle.

**Architecture:** One `aiohttp` process on the host (`src/mhg/`) plays the relay *connector* and the Chronos *NAS*, owns a per-agent lifecycle state machine and drives machines through a `MachineDriver` (Docker: `pause/unpause`). Hermes containers (`nousresearch/hermes-agent:v0.23.4`) dial it over WS and call its NAS endpoints; a fake OpenAI-compatible LLM container makes replies deterministic and traceable (`[agent-x] reçu : …`).

**Tech Stack:** Python 3.12, uv, aiohttp, docker SDK, PyJWT[crypto], cryptography, PyYAML, pytest + pytest-aiohttp, ruff.

**Spec:** `docs/superpowers/specs/2026-11-24-meta-hermes-gateway-design.md` — read it first.

## Global Constraints

- Python ≥ 3.12; manage everything with `uv` (`uv sync`, `uv run …`).
- English for code, comments, commits. UI copy may be French.
- Conventional commits, imperative mood. **Never add a `Co-Authored-By` trailer.** Never touch git config.
- Follow clean-code: small functions, intention-revealing names, no speculative features, no config nobody asked for.
- Hermes image: `nousresearch/hermes-agent:v0.23.4` (already pulled). Hermes source for reference: `/tmp/hermes-agent` (main @ 2506f5b). Wire facts there win over assumptions in this plan.
- Every relay WS frame we send is ONE JSON object followed by `"\n"`.
- Ports: HTTP `8080`, HTTPS `8443`; Hermes API server published on `127.0.0.1:<api_port>` (18641–18643).
- State dir: `.mhg/` (git-ignored). Docker network `mhg`. Container names `mhg-<agent_id>`, `mhg-fake-llm`.
- The sandbox's network setup is broken here: Bash commands that touch Docker or the network need `dangerouslyDisableSandbox: true`.
- Unit tests must not need Docker. Docker-dependent tests are marked `docker` or `e2e`; default `pytest` run excludes `e2e`.

## File map

| File | Responsibility |
|---|---|
| `pyproject.toml`, `agents.yaml`, `README.md` | project, agent declarations, how to run |
| `src/mhg/config.py` | `AgentConfig`, `Settings`, secret derivation |
| `src/mhg/registry.py` | `State`, `AgentRuntime`, `Registry` (state + events log) |
| `src/mhg/relay_auth.py` | upgrade token make/verify (Hermes-compatible) |
| `src/mhg/machines/base.py` | `MachineDriver` protocol, `MachineStatus` |
| `src/mhg/machines/fake.py` | `FakeDriver` for tests |
| `src/mhg/machines/docker.py` | `DockerDriver(mode)`, `container_name()` |
| `src/mhg/lifecycle.py` | wake (single-flight) / sleep decisions + `/sleep` `/wake` routes |
| `src/mhg/transcripts.py` | chat transcripts + outbound action handling |
| `src/mhg/relay.py` | `RelayHub`: WS connector, buffer, ack-gated drain |
| `src/mhg/channel.py` | stub channel API: routing + owner check |
| `src/mhg/admin.py` | admin JSON API + static pages |
| `src/mhg/chronos.py` | `JwtSigner`, `ChronosNas` (provision/cancel/list, timers, fire) |
| `src/mhg/tls.py` | local CA + server cert + CA bundle |
| `src/mhg/app.py` | wiring, two listeners, `main()` |
| `src/mhg/web/{admin,channel}.html` | minimal UIs (vanilla JS polling) |
| `fake_llm/{server.py,Dockerfile}` | deterministic OpenAI-compatible SSE server |
| `deploy/templates/{config.yaml.tmpl,auth.json.tmpl}` | Hermes `$HERMES_HOME` files |
| `scripts/fleet.py`, `scripts/cron_demo.py` | start/stop containers; create a demo cron |
| `tests/unit/*`, `tests/e2e/test_lifecycle.py` | tests |

---

### Task 1: Scaffold, config, registry, relay auth

**Files:**
- Create: `pyproject.toml`, `agents.yaml`, `src/mhg/__init__.py`, `src/mhg/config.py`, `src/mhg/registry.py`, `src/mhg/relay_auth.py`, `tests/__init__.py`, `tests/unit/__init__.py`, `tests/unit/conftest.py`, `tests/unit/test_config.py`, `tests/unit/test_registry.py`, `tests/unit/test_relay_auth.py`

**Interfaces — Produces:**
- `mhg.config`: `AgentConfig(id: str, bot_id: str, owner: str, api_port: int)` (frozen); `Settings(agents: tuple[AgentConfig, ...], master_key: bytes, state_dir: Path, public_host="host.docker.internal", http_port=8080, https_port=8443)` with `.secret(agent_id, purpose) -> str` and `.portal_url -> str`; constants `RELAY, NOUS, WAKE, API` (purpose names); `derive_secret(master_key, agent_id, purpose) -> str`; `load_settings(agents_file: Path, state_dir: Path) -> Settings`.
- `mhg.registry`: `State` (StrEnum: stopped, starting, running, draining, suspended, error); `ASLEEP` frozenset; `BufferedEvent(buffer_id, event)`; `AgentRuntime(config, state, buffer, wake_requested, last_activity)` with `.id`; `LogEntry(at, agent_id, kind, detail)`; `Registry(configs, clock=time.time)` with `get`, `find`, `by_bot`, `all`, `log`, `touch`, `set_state`, `async wait_for_state`, `events` (deque, newest last).
- `mhg.relay_auth`: `make_upgrade_token(gateway_id, secret, ttl_seconds=300, now=None) -> str`; `verify_upgrade_token(token, secret_for: Callable[[str], str | None], now=None) -> str | None`.

- [ ] **Step 1: Create the project files**

`pyproject.toml`:
```toml
[project]
name = "meta-hermes-gateway"
version = "0.1.0"
description = "POC: meta gateway fronting Hermes agents (relay connector + Chronos NAS + lifecycle)"
requires-python = ">=3.12"
dependencies = [
  "aiohttp>=3.10",
  "docker>=7.1",
  "PyJWT[crypto]>=2.9",
  "cryptography>=43",
  "PyYAML>=6",
]

[project.scripts]
mhg = "mhg.app:main"

[dependency-groups]
dev = ["pytest>=8", "pytest-aiohttp>=1.0", "pytest-asyncio>=0.24", "ruff>=0.6"]

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["src/mhg"]

[tool.pytest.ini_options]
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "function"
testpaths = ["tests"]
addopts = "-m 'not e2e'"
markers = [
  "docker: needs a local Docker daemon",
  "e2e: full scenario against real Hermes containers (slow)",
]

[tool.ruff]
line-length = 100
src = ["src", "tests", "scripts", "fake_llm"]
```

`agents.yaml`:
```yaml
agents:
  - {id: agent-a, bot_id: bot-a, owner: alice, api_port: 18641}
  - {id: agent-b, bot_id: bot-b, owner: bob, api_port: 18642}
  - {id: agent-c, bot_id: bot-c, owner: carol, api_port: 18643}
```

`src/mhg/__init__.py`: `"""Meta Hermes Gateway POC."""`

`tests/unit/conftest.py`:
```python
import pytest

from mhg.config import AgentConfig


@pytest.fixture
def agent_configs() -> tuple[AgentConfig, ...]:
    return (
        AgentConfig(id="agent-a", bot_id="bot-a", owner="alice", api_port=18641),
        AgentConfig(id="agent-b", bot_id="bot-b", owner="bob", api_port=18642),
    )
```

Run: `uv sync` — Expected: environment created, no error.

- [ ] **Step 2: Write failing tests**

`tests/unit/test_config.py`:
```python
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
```

`tests/unit/test_registry.py`:
```python
import asyncio

from mhg.registry import Registry, State


def test_by_bot_and_state_transitions_are_logged(agent_configs):
    registry = Registry(agent_configs, clock=lambda: 42.0)
    agent = registry.by_bot("bot-b")
    assert agent.id == "agent-b" and agent.state == State.STOPPED
    registry.set_state(agent, State.STARTING, "message")
    registry.set_state(agent, State.STARTING, "again")  # no-op, not logged
    assert [e.kind for e in registry.events] == ["state"]
    assert registry.events[-1].detail == "stopped → starting (message)"
    assert registry.by_bot("nope") is None


def test_running_clears_wake_requested(agent_configs):
    registry = Registry(agent_configs)
    agent = registry.get("agent-a")
    agent.wake_requested = True
    registry.set_state(agent, State.RUNNING, "relay connected")
    assert agent.wake_requested is False


async def test_wait_for_state(agent_configs):
    registry = Registry(agent_configs)
    agent = registry.get("agent-a")
    asyncio.get_running_loop().call_later(0.05, registry.set_state, agent, State.RUNNING, "x")
    assert await registry.wait_for_state(agent, State.RUNNING, timeout=1.0)
    assert not await registry.wait_for_state(agent, State.DRAINING, timeout=0.2)
```

`tests/unit/test_relay_auth.py`:
```python
import base64
import hashlib
import hmac

from mhg.relay_auth import make_upgrade_token, verify_upgrade_token


def hermes_token(gateway_id: str, secret: str, exp: int) -> str:
    """Byte-for-byte copy of hermes gateway/relay/auth.py make_token."""
    signed = f"{gateway_id}:{exp}"
    sig = hmac.new(secret.encode(), signed.encode(), hashlib.sha256).hexdigest()
    return base64.urlsafe_b64encode(f"{signed}:{sig}".encode()).decode().rstrip("=")


def secrets_of(mapping):
    return mapping.get


def test_accepts_a_token_minted_like_hermes():
    token = hermes_token("agent-a", "s3cret", exp=2_000)
    assert verify_upgrade_token(token, secrets_of({"agent-a": "s3cret"}), now=1_000) == "agent-a"


def test_rejects_expired_wrong_secret_unknown_and_garbage():
    token = hermes_token("agent-a", "s3cret", exp=2_000)
    assert verify_upgrade_token(token, secrets_of({"agent-a": "s3cret"}), now=3_000) is None
    assert verify_upgrade_token(token, secrets_of({"agent-a": "other"}), now=1_000) is None
    assert verify_upgrade_token(token, secrets_of({}), now=1_000) is None
    assert verify_upgrade_token("%%%", secrets_of({"agent-a": "s3cret"}), now=1_000) is None


def test_roundtrip_with_our_own_maker():
    token = make_upgrade_token("agent-b", "k", now=100)
    assert verify_upgrade_token(token, secrets_of({"agent-b": "k"}), now=200) == "agent-b"
```

- [ ] **Step 3: Run tests — expect FAIL** (`ModuleNotFoundError`)

Run: `uv run pytest tests/unit -q`

- [ ] **Step 4: Implement**

`src/mhg/config.py`:
```python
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


@dataclass(frozen=True)
class AgentConfig:
    id: str
    bot_id: str
    owner: str
    api_port: int


@dataclass(frozen=True)
class Settings:
    agents: tuple[AgentConfig, ...]
    master_key: bytes
    state_dir: Path
    public_host: str = "host.docker.internal"
    http_port: int = 8080
    https_port: int = 8443

    def secret(self, agent_id: str, purpose: str) -> str:
        return derive_secret(self.master_key, agent_id, purpose)

    @property
    def portal_url(self) -> str:
        return f"http://{self.public_host}:{self.http_port}"


def derive_secret(master_key: bytes, agent_id: str, purpose: str) -> str:
    return hmac.new(master_key, f"{purpose}:{agent_id}".encode(), hashlib.sha256).hexdigest()


def load_settings(agents_file: Path, state_dir: Path) -> Settings:
    raw = yaml.safe_load(agents_file.read_text())
    agents = tuple(AgentConfig(**entry) for entry in raw["agents"])
    return Settings(agents=agents, master_key=_master_key(state_dir), state_dir=state_dir)


def _master_key(state_dir: Path) -> bytes:
    state_dir.mkdir(parents=True, exist_ok=True)
    key_file = state_dir / "master.key"
    if not key_file.exists():
        key_file.write_bytes(secrets.token_bytes(32))
        key_file.chmod(0o600)
    return key_file.read_bytes()
```

`src/mhg/registry.py`:
```python
"""In-memory registry: each agent's lifecycle state, inbound buffer and an events log."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from enum import StrEnum

from mhg.config import AgentConfig


class State(StrEnum):
    STOPPED = "stopped"
    STARTING = "starting"
    RUNNING = "running"
    DRAINING = "draining"
    SUSPENDED = "suspended"
    ERROR = "error"


ASLEEP = frozenset({State.STOPPED, State.SUSPENDED, State.ERROR})


@dataclass
class BufferedEvent:
    buffer_id: str
    event: dict


@dataclass
class AgentRuntime:
    config: AgentConfig
    state: State = State.STOPPED
    buffer: list[BufferedEvent] = field(default_factory=list)
    wake_requested: bool = False
    last_activity: float | None = None

    @property
    def id(self) -> str:
        return self.config.id


@dataclass(frozen=True)
class LogEntry:
    at: float
    agent_id: str
    kind: str
    detail: str


class Registry:
    def __init__(
        self,
        configs: Iterable[AgentConfig],
        clock: Callable[[], float] = time.time,
        max_events: int = 100,
    ) -> None:
        self._agents = {config.id: AgentRuntime(config) for config in configs}
        self._clock = clock
        self.events: deque[LogEntry] = deque(maxlen=max_events)

    def get(self, agent_id: str) -> AgentRuntime:
        return self._agents[agent_id]

    def find(self, agent_id: str) -> AgentRuntime | None:
        return self._agents.get(agent_id)

    def by_bot(self, bot_id: str) -> AgentRuntime | None:
        return next((a for a in self._agents.values() if a.config.bot_id == bot_id), None)

    def all(self) -> list[AgentRuntime]:
        return list(self._agents.values())

    def log(self, agent_id: str, kind: str, detail: str = "") -> None:
        self.events.append(LogEntry(self._clock(), agent_id, kind, detail))

    def touch(self, agent: AgentRuntime) -> None:
        agent.last_activity = self._clock()

    def set_state(self, agent: AgentRuntime, state: State, reason: str) -> None:
        if agent.state == state:
            return
        previous, agent.state = agent.state, state
        if state == State.RUNNING:
            agent.wake_requested = False
        self.log(agent.id, "state", f"{previous} → {state} ({reason})")

    async def wait_for_state(
        self, agent: AgentRuntime, state: State, timeout: float, poll: float = 0.1
    ) -> bool:
        deadline = asyncio.get_running_loop().time() + timeout
        while agent.state != state:
            if asyncio.get_running_loop().time() >= deadline:
                return False
            await asyncio.sleep(poll)
        return True
```

`src/mhg/relay_auth.py`:
```python
"""Relay WS-upgrade bearer, byte-compatible with Hermes gateway/relay/auth.py.

token = base64url_nopad(f"{gateway_id}:{exp}:{hex(HMAC_SHA256(secret, f'{gateway_id}:{exp}'))}")
exp == 0 means "never expires".
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import time
from collections.abc import Callable


def _sign(payload: str, secret: str) -> str:
    return hmac.new(secret.encode(), payload.encode(), hashlib.sha256).hexdigest()


def make_upgrade_token(
    gateway_id: str, secret: str, ttl_seconds: int = 300, now: float | None = None
) -> str:
    exp = int(now if now is not None else time.time()) + ttl_seconds
    signed = f"{gateway_id}:{exp}"
    raw = f"{signed}:{_sign(signed, secret)}".encode()
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def verify_upgrade_token(
    token: str, secret_for: Callable[[str], str | None], now: float | None = None
) -> str | None:
    """Return the authenticated gateway id, or None."""
    try:
        raw = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode()
        gateway_id, exp_text, signature = raw.rsplit(":", 2)
        exp = int(exp_text)
    except (binascii.Error, UnicodeDecodeError, ValueError):
        return None
    secret = secret_for(gateway_id)
    if secret is None:
        return None
    if not hmac.compare_digest(signature, _sign(f"{gateway_id}:{exp_text}", secret)):
        return None
    current = now if now is not None else time.time()
    if exp != 0 and exp < current:
        return None
    return gateway_id
```

- [ ] **Step 5: Run tests and lint — expect PASS**

Run: `uv run pytest tests/unit -q && uv run ruff check .`

- [ ] **Step 6: Commit**

```bash
git add pyproject.toml uv.lock agents.yaml src tests
git commit -m "feat: add config, registry and relay upgrade auth"
```

---

### Task 2: Machine drivers

**Files:**
- Create: `src/mhg/machines/__init__.py`, `src/mhg/machines/base.py`, `src/mhg/machines/fake.py`, `src/mhg/machines/docker.py`, `tests/unit/test_fake_driver.py`, `tests/unit/test_docker_driver.py`

**Interfaces:**
- Consumes: nothing.
- Produces: `MachineStatus` (StrEnum: absent, running, suspended, stopped); `MachineDriver` Protocol with `async start(agent_id)`, `async suspend(agent_id)`, `async resume(agent_id)`, `async status(agent_id) -> MachineStatus`; `MachineError(Exception)`; `FakeDriver(statuses: dict[str, MachineStatus] | None = None)` with `.calls: list[tuple[str, str]]` and `.fail_on: set[str]` (op names that raise `MachineError`); `DockerDriver(mode: Literal["pause","stop"] = "pause", client=None)`; `container_name(agent_id) -> str` (= `f"mhg-{agent_id}"`).

- [ ] **Step 1: Write failing tests**

`tests/unit/test_fake_driver.py`:
```python
import pytest

from mhg.machines.base import MachineError, MachineStatus
from mhg.machines.fake import FakeDriver


async def test_fake_driver_tracks_status_and_calls():
    driver = FakeDriver({"agent-a": MachineStatus.STOPPED})
    await driver.start("agent-a")
    assert await driver.status("agent-a") == MachineStatus.RUNNING
    await driver.suspend("agent-a")
    assert await driver.status("agent-a") == MachineStatus.SUSPENDED
    await driver.resume("agent-a")
    assert driver.calls == [("start", "agent-a"), ("suspend", "agent-a"), ("resume", "agent-a")]
    assert await driver.status("unknown") == MachineStatus.ABSENT


async def test_fake_driver_can_fail():
    driver = FakeDriver({"agent-a": MachineStatus.SUSPENDED})
    driver.fail_on.add("resume")
    with pytest.raises(MachineError):
        await driver.resume("agent-a")
```

`tests/unit/test_docker_driver.py` (real Docker, tiny alpine container):
```python
import docker
import pytest

from mhg.machines.base import MachineStatus
from mhg.machines.docker import DockerDriver, container_name

pytestmark = pytest.mark.docker


@pytest.fixture
def alpine():
    client = docker.from_env()
    name = container_name("driver-test")
    for old in client.containers.list(all=True, filters={"name": f"^{name}$"}):
        old.remove(force=True)
    container = client.containers.create("alpine:3.20", ["sleep", "3600"], name=name)
    yield "driver-test"
    container.remove(force=True)


@pytest.mark.parametrize("mode, asleep", [("pause", MachineStatus.SUSPENDED), ("stop", MachineStatus.STOPPED)])
async def test_docker_driver_lifecycle(alpine, mode, asleep):
    driver = DockerDriver(mode=mode)
    assert await driver.status(alpine) == MachineStatus.STOPPED
    await driver.start(alpine)
    assert await driver.status(alpine) == MachineStatus.RUNNING
    await driver.suspend(alpine)
    assert await driver.status(alpine) == asleep
    await driver.resume(alpine)
    assert await driver.status(alpine) == MachineStatus.RUNNING


async def test_unknown_container_is_absent():
    assert await DockerDriver().status("does-not-exist") == MachineStatus.ABSENT
```

- [ ] **Step 2: Run — expect FAIL** (`uv run pytest tests/unit/test_fake_driver.py tests/unit/test_docker_driver.py -q`, Docker tests need `dangerouslyDisableSandbox: true`; pull `alpine:3.20` first if needed)

- [ ] **Step 3: Implement**

`src/mhg/machines/base.py`:
```python
"""Machine backend abstraction: anything that can start, suspend and resume an agent."""

from __future__ import annotations

from enum import StrEnum
from typing import Protocol


class MachineStatus(StrEnum):
    ABSENT = "absent"
    RUNNING = "running"
    SUSPENDED = "suspended"
    STOPPED = "stopped"


class MachineError(Exception):
    """A machine operation failed."""


class MachineDriver(Protocol):
    async def start(self, agent_id: str) -> None: ...
    async def suspend(self, agent_id: str) -> None: ...
    async def resume(self, agent_id: str) -> None: ...
    async def status(self, agent_id: str) -> MachineStatus: ...
```

`src/mhg/machines/fake.py`:
```python
"""In-memory driver for tests."""

from __future__ import annotations

from mhg.machines.base import MachineError, MachineStatus

_RESULT = {
    "start": MachineStatus.RUNNING,
    "suspend": MachineStatus.SUSPENDED,
    "resume": MachineStatus.RUNNING,
}


class FakeDriver:
    def __init__(self, statuses: dict[str, MachineStatus] | None = None) -> None:
        self.statuses = dict(statuses or {})
        self.calls: list[tuple[str, str]] = []
        self.fail_on: set[str] = set()

    async def start(self, agent_id: str) -> None:
        self._apply("start", agent_id)

    async def suspend(self, agent_id: str) -> None:
        self._apply("suspend", agent_id)

    async def resume(self, agent_id: str) -> None:
        self._apply("resume", agent_id)

    async def status(self, agent_id: str) -> MachineStatus:
        return self.statuses.get(agent_id, MachineStatus.ABSENT)

    def _apply(self, op: str, agent_id: str) -> None:
        self.calls.append((op, agent_id))
        if op in self.fail_on:
            raise MachineError(f"{op} failed for {agent_id}")
        self.statuses[agent_id] = _RESULT[op]
```

`src/mhg/machines/docker.py`:
```python
"""Docker backend. mode="pause" freezes the container (RAM kept, sub-second resume);
mode="stop" stops it (Hermes reboots on resume)."""

from __future__ import annotations

import asyncio
from typing import Literal

import docker
from docker.errors import DockerException, NotFound

from mhg.machines.base import MachineError, MachineStatus

_STATUS = {
    "running": MachineStatus.RUNNING,
    "paused": MachineStatus.SUSPENDED,
    "restarting": MachineStatus.RUNNING,
}


def container_name(agent_id: str) -> str:
    return f"mhg-{agent_id}"


class DockerDriver:
    def __init__(self, mode: Literal["pause", "stop"] = "pause", client=None) -> None:
        self._mode = mode
        self._client = client or docker.from_env()

    async def start(self, agent_id: str) -> None:
        await self._run(agent_id, lambda c: c.start())

    async def suspend(self, agent_id: str) -> None:
        await self._run(agent_id, lambda c: c.pause() if self._mode == "pause" else c.stop(timeout=15))

    async def resume(self, agent_id: str) -> None:
        await self._run(agent_id, lambda c: c.unpause() if self._mode == "pause" else c.start())

    async def status(self, agent_id: str) -> MachineStatus:
        def read() -> MachineStatus:
            try:
                container = self._client.containers.get(container_name(agent_id))
            except NotFound:
                return MachineStatus.ABSENT
            return _STATUS.get(container.status, MachineStatus.STOPPED)

        return await asyncio.to_thread(read)

    async def _run(self, agent_id: str, operation) -> None:
        def call() -> None:
            operation(self._client.containers.get(container_name(agent_id)))

        try:
            await asyncio.to_thread(call)
        except DockerException as exc:
            raise MachineError(str(exc)) from exc
```

`src/mhg/machines/__init__.py`: empty docstring `"""Machine drivers."""`.

- [ ] **Step 4: Run — expect PASS**: `uv run pytest tests/unit -q -m "not e2e" && uv run ruff check .`

- [ ] **Step 5: Commit** — `git add src/mhg/machines tests/unit && git commit -m "feat: add machine driver interface with docker and fake drivers"`

---

### Task 3: Lifecycle (wake / sleep) and the https sleep/wake routes

**Files:**
- Create: `src/mhg/lifecycle.py`, `tests/unit/test_lifecycle.py`

**Interfaces:**
- Consumes: `Registry`, `State`, `ASLEEP`, `AgentRuntime` (Task 1); `MachineDriver`, `MachineStatus` (Task 2).
- Produces: `Lifecycle(registry, driver, wake_timeout_s=120.0)` with
  - `async sync_from_machines() -> None` — initial states from machine status (running→starting, suspended→suspended, else stopped);
  - `ensure_awake(agent, reason) -> asyncio.Task | None` — non-blocking; no-op if `running`; sets `wake_requested`; starts a single-flight wake if asleep;
  - `async sleep(agent) -> bool` — suspend if `draining` and nothing pending, else False;
  - `add_routes(app, token_for: Callable[[str], str]) -> None` — `POST /sleep/{agent_id}`, `GET|POST /wake/{agent_id}` with `?token=`.

- [ ] **Step 1: Write failing tests**

`tests/unit/test_lifecycle.py`:
```python
import asyncio

from aiohttp import web

from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineStatus
from mhg.machines.fake import FakeDriver
from mhg.registry import BufferedEvent, Registry, State


def make(agent_configs, statuses, wake_timeout_s=1.0):
    registry = Registry(agent_configs)
    driver = FakeDriver(statuses)
    return registry, driver, Lifecycle(registry, driver, wake_timeout_s=wake_timeout_s)


async def test_sync_from_machines(agent_configs):
    registry, _, lifecycle = make(
        agent_configs, {"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.RUNNING}
    )
    await lifecycle.sync_from_machines()
    assert registry.get("agent-a").state == State.SUSPENDED
    assert registry.get("agent-b").state == State.STARTING


async def test_wake_resumes_only_the_target_once(agent_configs):
    registry, driver, lifecycle = make(
        agent_configs, {"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.SUSPENDED}
    )
    await lifecycle.sync_from_machines()
    agent = registry.get("agent-a")
    first = lifecycle.ensure_awake(agent, "message")
    second = lifecycle.ensure_awake(agent, "message")
    assert first is second
    await asyncio.sleep(0)  # let the wake task power the machine on
    registry.set_state(agent, State.RUNNING, "handshake")  # what the relay does on hello
    await first
    assert driver.calls == [("resume", "agent-a")]
    assert registry.get("agent-b").state == State.SUSPENDED


async def test_wake_starts_a_stopped_machine_and_errors_without_handshake(agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.STOPPED}, 0.2)
    agent = registry.get("agent-a")
    await lifecycle.ensure_awake(agent, "cron j1")
    assert driver.calls == [("start", "agent-a")]
    assert agent.state == State.ERROR


async def test_wake_failure_sets_error(agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.SUSPENDED})
    driver.fail_on.add("resume")
    agent = registry.get("agent-a")
    agent.state = State.SUSPENDED
    await lifecycle.ensure_awake(agent, "message")
    assert agent.state == State.ERROR


async def test_ensure_awake_is_noop_when_running_and_flags_when_draining(agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.RUNNING})
    agent = registry.get("agent-a")
    agent.state = State.RUNNING
    assert lifecycle.ensure_awake(agent, "cron") is None and not agent.wake_requested
    agent.state = State.DRAINING
    assert lifecycle.ensure_awake(agent, "message") is None and agent.wake_requested
    assert driver.calls == []


async def test_sleep_rules(agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.RUNNING})
    agent = registry.get("agent-a")
    agent.state = State.RUNNING
    assert not await lifecycle.sleep(agent)  # not draining
    agent.state = State.DRAINING
    agent.buffer.append(BufferedEvent("b1", {}))
    assert not await lifecycle.sleep(agent)  # pending inbound
    agent.buffer.clear()
    agent.wake_requested = True
    assert not await lifecycle.sleep(agent)  # pending wake (cron due)
    agent.wake_requested = False
    assert await lifecycle.sleep(agent)
    assert agent.state == State.SUSPENDED and driver.calls == [("suspend", "agent-a")]


async def test_routes_check_token(aiohttp_client, agent_configs):
    registry, driver, lifecycle = make(agent_configs, {"agent-a": MachineStatus.RUNNING})
    app = web.Application()
    lifecycle.add_routes(app, token_for=lambda agent_id: f"tok-{agent_id}")
    client = await aiohttp_client(app)
    assert (await client.post("/sleep/agent-a?token=bad")).status == 401
    assert (await client.post("/sleep/nobody?token=tok-nobody")).status == 404
    assert (await client.post("/sleep/agent-a?token=tok-agent-a")).status == 409
    registry.get("agent-a").state = State.DRAINING
    assert (await client.post("/sleep/agent-a?token=tok-agent-a")).status == 200
    assert (await client.get("/wake/agent-a?token=tok-agent-a")).status == 200
    await asyncio.sleep(0)  # let the wake task run
    assert ("resume", "agent-a") in driver.calls
```

- [ ] **Step 2: Run — expect FAIL**: `uv run pytest tests/unit/test_lifecycle.py -q`

- [ ] **Step 3: Implement** `src/mhg/lifecycle.py`:
```python
"""Per-agent wake/sleep decisions. Hermes decides when it is idle (relay going_idle +
POST /sleep); we decide when it must wake (buffered inbound, cron due, admin)."""

from __future__ import annotations

import asyncio
import hmac
from collections.abc import Callable

from aiohttp import web

from mhg.machines.base import MachineDriver, MachineStatus
from mhg.registry import ASLEEP, AgentRuntime, Registry, State

_STATE_AT_BOOT = {MachineStatus.RUNNING: State.STARTING, MachineStatus.SUSPENDED: State.SUSPENDED}


class Lifecycle:
    def __init__(self, registry: Registry, driver: MachineDriver, wake_timeout_s: float = 120.0):
        self._registry = registry
        self._driver = driver
        self._wake_timeout_s = wake_timeout_s
        self._waking: dict[str, asyncio.Task] = {}

    async def sync_from_machines(self) -> None:
        for agent in self._registry.all():
            status = await self._driver.status(agent.id)
            state = _STATE_AT_BOOT.get(status, State.STOPPED)
            self._registry.set_state(agent, state, f"machine {status}")

    def ensure_awake(self, agent: AgentRuntime, reason: str) -> asyncio.Task | None:
        if agent.state == State.RUNNING:
            return None
        agent.wake_requested = True
        if agent.state not in ASLEEP:
            return None
        task = self._waking.get(agent.id)
        if task is None or task.done():
            task = asyncio.create_task(self._wake(agent, reason))
            self._waking[agent.id] = task
        return task

    async def sleep(self, agent: AgentRuntime) -> bool:
        if agent.state != State.DRAINING or agent.buffer or agent.wake_requested:
            self._registry.log(agent.id, "sleep", f"refused (state={agent.state})")
            return False
        await self._driver.suspend(agent.id)
        self._registry.set_state(agent, State.SUSPENDED, "idle")
        return True

    async def _wake(self, agent: AgentRuntime, reason: str) -> None:
        self._registry.log(agent.id, "wake", reason)
        self._registry.set_state(agent, State.STARTING, reason)
        try:
            await self._power_on(agent.id)
        except Exception as exc:  # any driver failure leaves the agent in error
            self._registry.set_state(agent, State.ERROR, f"wake failed: {exc}")
            return
        if not await self._registry.wait_for_state(agent, State.RUNNING, self._wake_timeout_s):
            if agent.state == State.STARTING:
                self._registry.set_state(agent, State.ERROR, "no relay handshake in time")

    async def _power_on(self, agent_id: str) -> None:
        status = await self._driver.status(agent_id)
        if status == MachineStatus.SUSPENDED:
            await self._driver.resume(agent_id)
        elif status != MachineStatus.RUNNING:
            await self._driver.start(agent_id)

    def add_routes(self, app: web.Application, token_for: Callable[[str], str]) -> None:
        async def authorized_agent(request: web.Request) -> AgentRuntime:
            agent = self._registry.find(request.match_info["agent_id"])
            if agent is None:
                raise web.HTTPNotFound()
            if not hmac.compare_digest(request.query.get("token", ""), token_for(agent.id)):
                raise web.HTTPUnauthorized()
            return agent

        async def sleep(request: web.Request) -> web.Response:
            agent = await authorized_agent(request)
            if await self.sleep(agent):
                return web.json_response({"ok": True})
            return web.json_response({"ok": False}, status=409)

        async def wake(request: web.Request) -> web.Response:
            agent = await authorized_agent(request)
            self.ensure_awake(agent, "wake url")
            return web.json_response({"ok": True})

        app.router.add_post("/sleep/{agent_id}", sleep)
        app.router.add_route("*", "/wake/{agent_id}", wake)
```

Note: the `/sleep` handler suspends the machine **before** answering, as required by the spec.

- [ ] **Step 4: Run — expect PASS**: `uv run pytest tests/unit -q && uv run ruff check .`
- [ ] **Step 5: Commit** — `git commit -m "feat: add lifecycle wake/sleep orchestration"` (add the two files)

---

### Task 4: Transcripts and the relay connector (`RelayHub`)

**Files:**
- Create: `src/mhg/transcripts.py`, `src/mhg/relay.py`, `tests/unit/fake_hermes.py`, `tests/unit/test_transcripts.py`, `tests/unit/test_relay.py`

**Interfaces:**
- Consumes: `Registry`, `State`, `BufferedEvent`, `AgentRuntime` (Task 1); `verify_upgrade_token`, `make_upgrade_token` (Task 1); `Lifecycle.ensure_awake` (Task 3).
- Produces:
  - `mhg.transcripts`: `ChatMessage(id, sender, text, at)`; `Transcripts(clock=time.time)` with `append(bot_id, chat_id, sender, text) -> ChatMessage`, `get(bot_id, chat_id) -> list[ChatMessage]`, `handle_outbound(agent, action: dict) -> dict`.
  - `mhg.relay`: `DESCRIPTOR: dict`; `OutboundSink` Protocol (`handle_outbound`); `RelayHub(registry, lifecycle, sink, secret_for: Callable[[str], str | None])` with `async deliver(agent, event: dict) -> None`, `is_connected(agent_id) -> bool`, `add_routes(app)` (`GET /relay` WS, `POST /relay/policy`).
  - test helper `tests/unit/fake_hermes.py`: `FakeHermes` (see code).

Relay behaviour to implement (spec "Relay session" + "Lifecycle state machine"):
1. Upgrade: read `Authorization: Bearer <token>`; `verify_upgrade_token`; failure → accept then close `4401`.
2. One live session per agent; a new authenticated connection replaces the previous one.
3. `hello` with `botId` ≠ agent's `bot_id` → close `4403`. Else send `descriptor`, then drain.
4. Drain: while buffer non-empty send head as `inbound` with `bufferId`, wait for matching `inbound_ack`, pop, continue. Buffer empty → session live, state `running`.
5. `outbound` → `sink.handle_outbound` → `outbound_result` with the same `requestId`.
6. `going_idle` → session not live, state `draining`, reply `going_idle_ack`.
7. Socket closed: drop session; `running`/`starting` → `starting` ("relay socket closed"); other states unchanged.
8. `deliver`: live → send `inbound` (no bufferId); else append `BufferedEvent(uuid4().hex, event)`, log `buffered`, `lifecycle.ensure_awake(agent, "message")`.

- [ ] **Step 1: Write the fake Hermes helper and failing tests**

`tests/unit/fake_hermes.py`:
```python
"""Scripted stand-in for a Hermes gateway's relay transport (client side of /relay)."""

from __future__ import annotations

import json

from mhg.relay_auth import make_upgrade_token


class FakeHermes:
    def __init__(self, client, agent_id: str, secret: str, bot_id: str):
        self._client = client
        self.agent_id, self.secret, self.bot_id = agent_id, secret, bot_id
        self.ws = None
        self._pending: list[dict] = []

    async def connect(self, token: str | None = None) -> None:
        token = token or make_upgrade_token(self.agent_id, self.secret)
        self.ws = await self._client.ws_connect(
            "/relay", headers={"Authorization": f"Bearer {token}"}
        )

    async def send(self, frame: dict) -> None:
        await self.ws.send_str(json.dumps(frame) + "\n")

    async def recv(self, timeout: float = 2.0) -> dict:
        while not self._pending:
            msg = await self.ws.receive(timeout=timeout)
            if msg.type.name != "TEXT":
                return {"type": "_closed", "code": self.ws.close_code}
            assert msg.data.endswith("\n"), "every relay frame must end with a newline"
            self._pending += [json.loads(line) for line in msg.data.splitlines() if line]
        return self._pending.pop(0)

    async def handshake(self) -> dict:
        await self.send({"type": "hello", "platform": "telegram", "botId": self.bot_id})
        return await self.recv()
```

`tests/unit/test_transcripts.py`:
```python
from mhg.config import AgentConfig
from mhg.registry import AgentRuntime
from mhg.transcripts import Transcripts

AGENT = AgentRuntime(AgentConfig("agent-a", "bot-a", "alice", 18641))


def test_send_appends_agent_message_to_the_agents_bot_chat():
    transcripts = Transcripts(clock=lambda: 1.0)
    result = transcripts.handle_outbound(AGENT, {"op": "send", "chat_id": "alice", "content": "hi"})
    assert result["success"] is True
    [message] = transcripts.get("bot-a", "alice")
    assert (message.sender, message.text, message.id) == ("agent", "hi", result["message_id"])


def test_edit_replaces_text_and_other_ops_succeed():
    transcripts = Transcripts()
    sent = transcripts.handle_outbound(AGENT, {"op": "send", "chat_id": "alice", "content": "v1"})
    edit = {"op": "edit", "chat_id": "alice", "message_id": sent["message_id"], "content": "v2"}
    assert transcripts.handle_outbound(AGENT, edit) == {"success": True}
    assert transcripts.get("bot-a", "alice")[0].text == "v2"
    assert transcripts.handle_outbound(AGENT, {"op": "typing", "chat_id": "alice"}) == {"success": True}
    info = transcripts.handle_outbound(AGENT, {"op": "get_chat_info", "chat_id": "alice"})
    assert info["name"] == "alice" and info["type"] == "dm"
```

`tests/unit/test_relay.py`:
```python
import asyncio

import pytest
from aiohttp import web

from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineStatus
from mhg.machines.fake import FakeDriver
from mhg.registry import Registry, State
from mhg.relay import RelayHub
from mhg.transcripts import Transcripts
from tests.unit.fake_hermes import FakeHermes

SECRETS = {"agent-a": "sa", "agent-b": "sb"}


def event(text: str) -> dict:
    return {"text": text, "message_type": "text",
            "source": {"platform": "telegram", "chat_id": "alice", "chat_type": "dm",
                       "user_id": "alice", "user_name": "alice"}}


@pytest.fixture
async def env(aiohttp_client, agent_configs):
    registry = Registry(agent_configs)
    driver = FakeDriver({"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.SUSPENDED})
    lifecycle = Lifecycle(registry, driver, wake_timeout_s=5)
    await lifecycle.sync_from_machines()
    transcripts = Transcripts()
    hub = RelayHub(registry, lifecycle, transcripts, secret_for=SECRETS.get)
    app = web.Application()
    hub.add_routes(app)
    client = await aiohttp_client(app)
    return registry, driver, hub, transcripts, client


async def test_bad_token_closes_4401(env):
    *_, client = env
    hermes = FakeHermes(client, "agent-a", "wrong", "bot-a")
    await hermes.connect()
    assert (await hermes.recv())["code"] == 4401


async def test_bot_mismatch_closes_4403(env):
    *_, client = env
    hermes = FakeHermes(client, "agent-a", "sa", "bot-b")
    await hermes.connect()
    assert (await hermes.handshake())["code"] == 4403


async def test_handshake_then_live_delivery_and_outbound(env):
    registry, _, hub, transcripts, client = env
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    descriptor = await hermes.handshake()
    assert descriptor["type"] == "descriptor"
    assert descriptor["descriptor"]["contract_version"] == 1
    agent = registry.get("agent-a")
    assert agent.state == State.RUNNING and hub.is_connected("agent-a")

    await hub.deliver(agent, event("bonjour"))
    inbound = await hermes.recv()
    assert inbound["type"] == "inbound" and "bufferId" not in inbound

    await hermes.send({"type": "outbound", "requestId": "r1",
                       "action": {"op": "send", "chat_id": "alice", "content": "[agent-a] ok"}})
    result = await hermes.recv()
    assert result["type"] == "outbound_result" and result["requestId"] == "r1"
    assert result["result"]["success"] is True
    assert transcripts.get("bot-a", "alice")[0].text == "[agent-a] ok"


async def test_buffer_wakes_only_target_and_drains_exactly_once_in_order(env):
    registry, driver, hub, _, client = env
    agent = registry.get("agent-a")
    await hub.deliver(agent, event("one"))
    await hub.deliver(agent, event("two"))
    assert len(agent.buffer) == 2
    await asyncio.sleep(0)  # let the wake task run
    assert driver.calls == [("resume", "agent-a")]
    assert registry.get("agent-b").state == State.SUSPENDED

    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    first = await hermes.recv()
    assert first["event"]["text"] == "one" and first["bufferId"]
    assert agent.state == State.STARTING  # not live until drained
    await hermes.send({"type": "inbound_ack", "bufferId": first["bufferId"]})
    second = await hermes.recv()
    assert second["event"]["text"] == "two"
    await hermes.send({"type": "inbound_ack", "bufferId": second["bufferId"]})
    await hermes.send({"type": "inbound_ack", "bufferId": second["bufferId"]})  # duplicate ack ignored
    await registry.wait_for_state(agent, State.RUNNING, timeout=2)
    assert agent.buffer == [] and agent.state == State.RUNNING


async def test_going_idle_flips_to_buffered(env):
    registry, driver, hub, _, client = env
    agent = registry.get("agent-a")
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    await hermes.send({"type": "going_idle"})
    assert (await hermes.recv())["type"] == "going_idle_ack"
    assert agent.state == State.DRAINING
    await hermes.ws.close()
    await hub.deliver(agent, event("late"))
    assert len(agent.buffer) == 1 and agent.wake_requested
    assert agent.state == State.DRAINING  # stays draining after the dormant close
    assert driver.calls == []  # not asleep yet: no machine action


async def test_unexpected_close_while_running_goes_starting(env):
    registry, _, _, _, client = env
    hermes = FakeHermes(client, "agent-a", "sa", "bot-a")
    await hermes.connect()
    await hermes.handshake()
    await hermes.ws.close()
    agent = registry.get("agent-a")
    assert await registry.wait_for_state(agent, State.STARTING, timeout=2)


async def test_relay_policy_is_accepted(env):
    *_, client = env
    assert (await client.post("/relay/policy", json={"platform": "telegram"})).status == 200
```

- [ ] **Step 2: Run — expect FAIL**: `uv run pytest tests/unit/test_transcripts.py tests/unit/test_relay.py -q`

- [ ] **Step 3: Implement**

`src/mhg/transcripts.py`:
```python
"""Chat transcripts of the stub channel, keyed by (bot_id, chat_id). Also the sink for
agents' outbound actions: what an agent sends lands in its own bot's chat."""

from __future__ import annotations

import time
import uuid
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass

from mhg.registry import AgentRuntime

_MESSAGE_OPS = {"send", "send_media", "prompt"}


@dataclass
class ChatMessage:
    id: str
    sender: str  # "user" | "agent"
    text: str
    at: float


class Transcripts:
    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self._clock = clock
        self._chats: dict[tuple[str, str], list[ChatMessage]] = defaultdict(list)

    def append(self, bot_id: str, chat_id: str, sender: str, text: str) -> ChatMessage:
        message = ChatMessage(uuid.uuid4().hex[:12], sender, text, self._clock())
        self._chats[(bot_id, chat_id)].append(message)
        return message

    def get(self, bot_id: str, chat_id: str) -> list[ChatMessage]:
        return list(self._chats.get((bot_id, chat_id), []))

    def handle_outbound(self, agent: AgentRuntime, action: dict) -> dict:
        op = action.get("op")
        chat_id = str(action.get("chat_id", ""))
        if op in _MESSAGE_OPS:
            text = action.get("content") or action.get("source_url") or ""
            message = self.append(agent.config.bot_id, chat_id, "agent", text)
            return {"success": True, "message_id": message.id}
        if op == "edit":
            self._edit(agent.config.bot_id, chat_id, action.get("message_id"), action.get("content", ""))
            return {"success": True}
        if op == "get_chat_info":
            return {"success": True, "name": chat_id, "type": "dm"}
        return {"success": True}

    def _edit(self, bot_id: str, chat_id: str, message_id: str | None, text: str) -> None:
        for message in self._chats.get((bot_id, chat_id), []):
            if message.id == message_id:
                message.text = text
```

`src/mhg/relay.py`:
```python
"""Relay connector side (Hermes relay-connector-contract v1), one WS session per agent.

Inbound is delivered live when the agent's session is live; otherwise it is buffered and
replayed in order, ack-gated, after the next handshake."""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

from aiohttp import WSMsgType, web

from mhg.lifecycle import Lifecycle
from mhg.registry import AgentRuntime, BufferedEvent, Registry, State
from mhg.relay_auth import verify_upgrade_token

logger = logging.getLogger(__name__)

DESCRIPTOR = {
    "contract_version": 1,
    "platform": "telegram",
    "label": "Stub",
    "max_message_length": 4096,
    "supports_draft_streaming": False,
    "supports_edit": False,
    "supports_threads": False,
    "markdown_dialect": "plain",
    "len_unit": "chars",
    "supported_ops": ["send", "typing", "get_chat_info"],
}

CLOSE_UNAUTHORIZED = 4401
CLOSE_WRONG_BOT = 4403


class OutboundSink(Protocol):
    def handle_outbound(self, agent: AgentRuntime, action: dict) -> dict: ...


@dataclass
class _Session:
    agent: AgentRuntime
    ws: web.WebSocketResponse
    live: bool = False
    in_flight: str | None = None  # bufferId awaiting its inbound_ack


async def _send(ws: web.WebSocketResponse, frame: dict) -> None:
    await ws.send_str(json.dumps(frame) + "\n")


class RelayHub:
    def __init__(
        self,
        registry: Registry,
        lifecycle: Lifecycle,
        sink: OutboundSink,
        secret_for: Callable[[str], str | None],
    ) -> None:
        self._registry = registry
        self._lifecycle = lifecycle
        self._sink = sink
        self._secret_for = secret_for
        self._sessions: dict[str, _Session] = {}
        self._handlers = {
            "hello": self._on_hello,
            "outbound": self._on_outbound,
            "going_idle": self._on_going_idle,
            "inbound_ack": self._on_inbound_ack,
            "interrupt": self._on_interrupt,
        }

    def add_routes(self, app: web.Application) -> None:
        app.router.add_get("/relay", self._handle_ws)
        app.router.add_post("/relay/policy", self._accept_policy)

    def is_connected(self, agent_id: str) -> bool:
        return agent_id in self._sessions

    async def deliver(self, agent: AgentRuntime, event: dict) -> None:
        self._registry.touch(agent)
        session = self._sessions.get(agent.id)
        if session and session.live:
            await _send(session.ws, {"type": "inbound", "event": event})
            return
        agent.buffer.append(BufferedEvent(uuid.uuid4().hex, event))
        self._registry.log(agent.id, "buffered", f"{len(agent.buffer)} pending")
        self._lifecycle.ensure_awake(agent, "message")

    async def _accept_policy(self, request: web.Request) -> web.Response:
        return web.json_response({"ok": True})

    async def _handle_ws(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        agent = self._authenticate(request)
        if agent is None:
            await ws.close(code=CLOSE_UNAUTHORIZED, message=b"unauthorized")
            return ws
        session = await self._open_session(agent, ws)
        try:
            async for message in ws:
                if message.type == WSMsgType.TEXT:
                    await self._on_text(session, message.data)
        finally:
            self._close_session(session)
        return ws

    def _authenticate(self, request: web.Request) -> AgentRuntime | None:
        header = request.headers.get("Authorization", "")
        token = header.removeprefix("Bearer ").strip()
        agent_id = verify_upgrade_token(token, self._secret_for) if token else None
        return self._registry.find(agent_id) if agent_id else None

    async def _open_session(self, agent: AgentRuntime, ws: web.WebSocketResponse) -> _Session:
        previous = self._sessions.get(agent.id)
        session = _Session(agent, ws)
        self._sessions[agent.id] = session
        if previous:
            await previous.ws.close()
        return session

    def _close_session(self, session: _Session) -> None:
        agent = session.agent
        if self._sessions.get(agent.id) is not session:
            return
        del self._sessions[agent.id]
        if agent.state in (State.RUNNING, State.STARTING):
            self._registry.set_state(agent, State.STARTING, "relay socket closed")

    async def _on_text(self, session: _Session, data: str) -> None:
        for line in data.splitlines():
            if not line.strip():
                continue
            try:
                frame = json.loads(line)
            except json.JSONDecodeError:
                logger.warning("relay: malformed frame from %s", session.agent.id)
                continue
            handler = self._handlers.get(frame.get("type"))
            if handler:
                await handler(session, frame)

    async def _on_hello(self, session: _Session, frame: dict) -> None:
        agent = session.agent
        if frame.get("botId") != agent.config.bot_id:
            self._registry.log(agent.id, "error", f"hello for foreign bot {frame.get('botId')}")
            await session.ws.close(code=CLOSE_WRONG_BOT, message=b"bot mismatch")
            return
        await _send(session.ws, {"type": "descriptor", "descriptor": DESCRIPTOR})
        self._registry.log(agent.id, "relay", "handshake")
        await self._drain_next(session)

    async def _drain_next(self, session: _Session) -> None:
        agent = session.agent
        if not agent.buffer:
            session.live, session.in_flight = True, None
            self._registry.set_state(agent, State.RUNNING, "relay connected")
            return
        head = agent.buffer[0]
        session.in_flight = head.buffer_id
        await _send(session.ws, {"type": "inbound", "event": head.event, "bufferId": head.buffer_id})

    async def _on_inbound_ack(self, session: _Session, frame: dict) -> None:
        if session.in_flight is None or frame.get("bufferId") != session.in_flight:
            return
        session.agent.buffer.pop(0)
        self._registry.log(session.agent.id, "drained", frame["bufferId"][:8])
        await self._drain_next(session)

    async def _on_outbound(self, session: _Session, frame: dict) -> None:
        self._registry.touch(session.agent)
        result = self._sink.handle_outbound(session.agent, frame.get("action") or {})
        await _send(session.ws, {
            "type": "outbound_result", "requestId": frame.get("requestId"), "result": result,
        })

    async def _on_going_idle(self, session: _Session, frame: dict) -> None:
        session.live = False
        self._registry.set_state(session.agent, State.DRAINING, "going_idle")
        await _send(session.ws, {"type": "going_idle_ack"})

    async def _on_interrupt(self, session: _Session, frame: dict) -> None:
        self._registry.log(session.agent.id, "interrupt", str(frame.get("session_key")))
```

- [ ] **Step 4: Run — expect PASS**: `uv run pytest tests/unit -q && uv run ruff check .`
- [ ] **Step 5: Commit** — `git commit -m "feat: add relay connector with buffered, ack-gated delivery"`

---

### Task 5: Stub channel, admin API and the two UI pages

**Files:**
- Create: `src/mhg/channel.py`, `src/mhg/admin.py`, `src/mhg/web/channel.html`, `src/mhg/web/admin.html`, `tests/unit/test_channel.py`, `tests/unit/test_admin.py`

**Interfaces:**
- Consumes: `Registry`, `State` (T1), `MachineDriver` (T2), `Lifecycle.ensure_awake` (T3), `RelayHub.deliver/is_connected`, `Transcripts` (T4). For `admin`, an `armed_for(agent_id) -> list` callable (provided by Chronos in Task 6; each item has `.job_id: str` and `.fire_at: datetime`).
- Produces:
  - `ChannelService(registry, relay, transcripts)` with `async post_message(bot_id, user_id, text) -> tuple[int, dict]` and `add_routes(app)`: `POST /api/channel/messages` (JSON `{bot_id, user_id, text}`), `GET /api/channel/transcript?bot_id=&user_id=` → `{"messages":[{id,sender,text,at}]}`, `GET /channel` (page).
  - `add_admin_routes(app, registry, lifecycle, relay, driver, armed_for)`: `GET /api/admin/state`, `POST /api/admin/agents/{agent_id}/wake`, `GET /admin` (page), `GET /` → 302 `/admin`.
  - Admin state JSON: `{"agents":[{"id","bot_id","owner","state","machine","connected","buffered","armed":[{"job_id","fire_at"}],"last_activity"}],"events":[{"at","agent_id","kind","detail"}]}` (events newest first).

- [ ] **Step 1: Write failing tests**

`tests/unit/test_channel.py`:
```python
import asyncio

import pytest
from aiohttp import web

from mhg.channel import ChannelService
from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineStatus
from mhg.machines.fake import FakeDriver
from mhg.registry import Registry, State
from mhg.relay import RelayHub
from mhg.transcripts import Transcripts


@pytest.fixture
async def env(aiohttp_client, agent_configs):
    registry = Registry(agent_configs)
    driver = FakeDriver({"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.SUSPENDED})
    lifecycle = Lifecycle(registry, driver, wake_timeout_s=5)
    await lifecycle.sync_from_machines()
    transcripts = Transcripts()
    relay = RelayHub(registry, lifecycle, transcripts, secret_for=lambda _: None)
    channel = ChannelService(registry, relay, transcripts)
    app = web.Application()
    channel.add_routes(app)
    return registry, driver, await aiohttp_client(app)


async def test_owner_message_is_buffered_and_wakes_only_its_agent(env):
    registry, driver, client = env
    resp = await client.post("/api/channel/messages",
                             json={"bot_id": "bot-a", "user_id": "alice", "text": "salut"})
    assert resp.status == 202
    await asyncio.sleep(0.05)  # let the wake task run
    agent = registry.get("agent-a")
    assert agent.buffer[0].event["text"] == "salut"
    assert agent.buffer[0].event["source"] == {
        "platform": "telegram", "chat_id": "alice", "chat_type": "dm",
        "user_id": "alice", "user_name": "alice", "message_id": agent.buffer[0].event["message_id"],
    }
    assert driver.calls == [("resume", "agent-a")]
    transcript = await (await client.get("/api/channel/transcript?bot_id=bot-a&user_id=alice")).json()
    assert [m["text"] for m in transcript["messages"]] == ["salut"]


async def test_non_owner_is_refused_without_waking(env):
    registry, driver, client = env
    resp = await client.post("/api/channel/messages",
                             json={"bot_id": "bot-a", "user_id": "bob", "text": "intrus"})
    assert resp.status == 403
    assert driver.calls == [] and registry.get("agent-a").buffer == []
    assert registry.get("agent-a").state == State.SUSPENDED
    assert registry.events[-1].kind == "rejected"


async def test_unknown_bot_and_bad_body(env):
    _, _, client = env
    assert (await client.post("/api/channel/messages",
                              json={"bot_id": "bot-z", "user_id": "x", "text": "t"})).status == 404
    assert (await client.post("/api/channel/messages", json={"bot_id": "bot-a"})).status == 400
```

`tests/unit/test_admin.py`:
```python
from datetime import UTC, datetime
from types import SimpleNamespace

from aiohttp import web

from mhg.admin import add_admin_routes
from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineStatus
from mhg.machines.fake import FakeDriver
from mhg.registry import Registry
from mhg.relay import RelayHub
from mhg.transcripts import Transcripts


async def test_admin_state_and_wake(aiohttp_client, agent_configs):
    registry = Registry(agent_configs)
    driver = FakeDriver({"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.RUNNING})
    lifecycle = Lifecycle(registry, driver, wake_timeout_s=5)
    await lifecycle.sync_from_machines()
    relay = RelayHub(registry, lifecycle, Transcripts(), secret_for=lambda _: None)
    fire_at = datetime(2026, 11, 24, 18, 0, tzinfo=UTC)
    armed = {"agent-a": [SimpleNamespace(job_id="j1", fire_at=fire_at)]}
    app = web.Application()
    add_admin_routes(app, registry, lifecycle, relay, driver, lambda agent_id: armed.get(agent_id, []))
    client = await aiohttp_client(app)

    state = await (await client.get("/api/admin/state")).json()
    row = state["agents"][0]
    assert row["id"] == "agent-a" and row["state"] == "suspended" and row["machine"] == "suspended"
    assert row["armed"] == [{"job_id": "j1", "fire_at": fire_at.isoformat()}]
    assert row["connected"] is False and row["buffered"] == 0
    assert state["events"][0]["kind"] == "state"

    assert (await client.post("/api/admin/agents/agent-a/wake")).status == 202
    assert (await client.post("/api/admin/agents/nobody/wake")).status == 404
    assert (await client.get("/admin")).status == 200
```

- [ ] **Step 2: Run — expect FAIL**

- [ ] **Step 3: Implement**

`src/mhg/channel.py`:
```python
"""Stub messaging channel: one bot per agent, only the bot's owner may talk to it."""

from __future__ import annotations

import uuid
from pathlib import Path

from aiohttp import web

from mhg.registry import Registry
from mhg.relay import RelayHub
from mhg.transcripts import Transcripts

PAGE = Path(__file__).parent / "web" / "channel.html"


def message_event(message_id: str, user_id: str, text: str) -> dict:
    """A Telegram-like DM, normalized as a relay MessageEvent (contract §3)."""
    return {
        "text": text,
        "message_type": "text",
        "message_id": message_id,
        "source": {
            "platform": "telegram",
            "chat_id": user_id,
            "chat_type": "dm",
            "user_id": user_id,
            "user_name": user_id,
            "message_id": message_id,
        },
    }


class ChannelService:
    def __init__(self, registry: Registry, relay: RelayHub, transcripts: Transcripts) -> None:
        self._registry = registry
        self._relay = relay
        self._transcripts = transcripts

    async def post_message(self, bot_id: str, user_id: str, text: str) -> tuple[int, dict]:
        agent = self._registry.by_bot(bot_id)
        if agent is None:
            return 404, {"error": f"unknown bot {bot_id}"}
        if user_id != agent.config.owner:
            self._registry.log(agent.id, "rejected", f"{user_id} is not the owner of {bot_id}")
            return 403, {"error": f"{user_id} n'est pas autorisé à parler à {bot_id}"}
        message = self._transcripts.append(bot_id, user_id, "user", text)
        await self._relay.deliver(agent, message_event(message.id, user_id, text))
        return 202, {"message_id": message.id, "agent_state": str(agent.state)}

    def add_routes(self, app: web.Application) -> None:
        app.router.add_post("/api/channel/messages", self._post)
        app.router.add_get("/api/channel/transcript", self._transcript)
        app.router.add_get("/channel", lambda _: web.FileResponse(PAGE))

    async def _post(self, request: web.Request) -> web.Response:
        body = await request.json()
        try:
            bot_id, user_id, text = body["bot_id"], body["user_id"], body["text"]
        except KeyError as missing:
            return web.json_response({"error": f"missing {missing}"}, status=400)
        status, payload = await self.post_message(bot_id, user_id, text)
        return web.json_response(payload, status=status)

    async def _transcript(self, request: web.Request) -> web.Response:
        messages = self._transcripts.get(request.query["bot_id"], request.query["user_id"])
        return web.json_response({"messages": [vars(m) for m in messages]})
```

`src/mhg/admin.py`:
```python
"""Admin view: every agent with its lifecycle state, machine status, buffer and crons."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from pathlib import Path

from aiohttp import web

from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineDriver
from mhg.registry import AgentRuntime, Registry
from mhg.relay import RelayHub

PAGE = Path(__file__).parent / "web" / "admin.html"


def add_admin_routes(
    app: web.Application,
    registry: Registry,
    lifecycle: Lifecycle,
    relay: RelayHub,
    driver: MachineDriver,
    armed_for: Callable[[str], Sequence],
) -> None:
    async def agent_row(agent: AgentRuntime) -> dict:
        return {
            "id": agent.id,
            "bot_id": agent.config.bot_id,
            "owner": agent.config.owner,
            "state": str(agent.state),
            "machine": str(await driver.status(agent.id)),
            "connected": relay.is_connected(agent.id),
            "buffered": len(agent.buffer),
            "armed": [{"job_id": j.job_id, "fire_at": j.fire_at.isoformat()} for j in armed_for(agent.id)],
            "last_activity": agent.last_activity,
        }

    async def state(_: web.Request) -> web.Response:
        agents = [await agent_row(agent) for agent in registry.all()]
        events = [vars(e) for e in reversed(registry.events)]
        return web.json_response({"agents": agents, "events": events})

    async def wake(request: web.Request) -> web.Response:
        agent = registry.find(request.match_info["agent_id"])
        if agent is None:
            raise web.HTTPNotFound()
        lifecycle.ensure_awake(agent, "admin")
        return web.json_response({"state": str(agent.state)}, status=202)

    app.router.add_get("/api/admin/state", state)
    app.router.add_post("/api/admin/agents/{agent_id}/wake", wake)
    app.router.add_get("/admin", lambda _: web.FileResponse(PAGE))
    app.router.add_get("/", lambda _: web.HTTPFound("/admin"))
```
(`LogEntry` is a frozen dataclass: `vars()` works on it; if not, use `dataclasses.asdict`.)

`src/mhg/web/channel.html` — single page, French copy, no framework:
```html
<!doctype html>
<html lang="fr"><head><meta charset="utf-8"><title>Canal stub</title>
<style>
 body{font-family:system-ui,sans-serif;max-width:720px;margin:2rem auto}
 #chat{border:1px solid #ccc;height:420px;overflow-y:auto;padding:.5rem}
 .user{text-align:right}.agent{color:#0a5}.msg{margin:.3rem 0}
 #err{color:#c00;min-height:1.2em}
</style></head><body>
<h1>Canal stub</h1>
<p>Utilisateur <select id="user"><option>alice</option><option>bob</option><option>carol</option></select>
 → bot <select id="bot"><option>bot-a</option><option>bot-b</option><option>bot-c</option></select>
 · <a href="/admin">admin</a></p>
<div id="chat"></div>
<form id="f"><input id="text" size="60" autocomplete="off" placeholder="Message"> <button>Envoyer</button></form>
<p id="err"></p>
<script>
const $ = (id) => document.getElementById(id);
async function refresh() {
  const q = new URLSearchParams({bot_id: $("bot").value, user_id: $("user").value});
  const {messages} = await (await fetch(`/api/channel/transcript?${q}`)).json();
  $("chat").innerHTML = messages.map(m =>
    `<div class="msg ${m.sender}">${m.sender === "user" ? $("user").value : $("bot").value} : ${m.text.replace(/</g, "&lt;")}</div>`).join("");
}
$("f").onsubmit = async (e) => {
  e.preventDefault();
  const body = {bot_id: $("bot").value, user_id: $("user").value, text: $("text").value};
  const resp = await fetch("/api/channel/messages", {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body)});
  const data = await resp.json();
  $("err").textContent = resp.ok ? `envoyé (agent ${data.agent_state})` : `refusé : ${data.error}`;
  $("text").value = "";
  refresh();
};
["user", "bot"].forEach(id => $(id).onchange = refresh);
setInterval(refresh, 1000); refresh();
</script></body></html>
```

`src/mhg/web/admin.html`:
```html
<!doctype html>
<html lang="fr"><head><meta charset="utf-8"><title>Meta gateway — admin</title>
<style>
 body{font-family:system-ui,sans-serif;margin:2rem}
 table{border-collapse:collapse}td,th{border:1px solid #ccc;padding:.3rem .6rem;text-align:left}
 .running{background:#d4f7d4}.starting{background:#fff3c4}.draining{background:#ffe0b3}
 .suspended{background:#dde8ff}.stopped{background:#eee}.error{background:#ffd0d0}
 #events{font-family:monospace;font-size:.85rem}
</style></head><body>
<h1>Agents <small><a href="/channel">canal</a></small></h1>
<table><thead><tr><th>agent</th><th>bot</th><th>propriétaire</th><th>état</th><th>machine</th>
<th>relay</th><th>en attente</th><th>crons armés</th><th>dernière activité</th><th></th></tr></thead>
<tbody id="agents"></tbody></table>
<h2>Événements</h2><div id="events"></div>
<script>
const t = (s) => s ? new Date(s * 1000).toLocaleTimeString() : "—";
async function wake(id) { await fetch(`/api/admin/agents/${id}/wake`, {method: "POST"}); refresh(); }
async function refresh() {
  const {agents, events} = await (await fetch("/api/admin/state")).json();
  document.getElementById("agents").innerHTML = agents.map(a => `<tr class="${a.state}">
    <td>${a.id}</td><td>${a.bot_id}</td><td>${a.owner}</td><td><b>${a.state}</b></td><td>${a.machine}</td>
    <td>${a.connected ? "connecté" : "—"}</td><td>${a.buffered}</td>
    <td>${a.armed.map(j => `${j.job_id} @ ${new Date(j.fire_at).toLocaleTimeString()}`).join("<br>") || "—"}</td>
    <td>${t(a.last_activity)}</td><td><button onclick="wake('${a.id}')">réveiller</button></td></tr>`).join("");
  document.getElementById("events").innerHTML = events.map(e =>
    `<div>${t(e.at)} [${e.agent_id}] ${e.kind} ${e.detail.replace(/</g, "&lt;")}</div>`).join("");
}
setInterval(refresh, 1000); refresh();
</script></body></html>
```

- [ ] **Step 4: Run — expect PASS**: `uv run pytest tests/unit -q && uv run ruff check .`
- [ ] **Step 5: Commit** — `git commit -m "feat: add stub channel, admin API and UI pages"`

---

### Task 6: Chronos NAS (provision/cancel/list, timers, JWT, fire)

**Files:**
- Create: `src/mhg/chronos.py`, `tests/unit/test_chronos.py`

**Interfaces:**
- Consumes: `Registry`, `State`, `AgentRuntime` (T1), `Lifecycle.ensure_awake` (T3).
- Produces:
  - `JwtSigner.load_or_create(path: Path) -> JwtSigner`; `.jwks() -> dict`; `.mint(*, issuer: str, audience: str, ttl_s: int = 120, now: int | None = None) -> str` (RS256, header `kid`, claims `iss, aud, purpose="cron_fire", iat, nbf, exp`).
  - `HttpPost = Callable[[str, str, dict], Awaitable[int]]` — `(url, bearer, json_body) -> HTTP status`; raises `OSError` / `aiohttp.ClientError` / `TimeoutError` on transport failure.
  - `ArmedJob(agent_id, job_id, fire_at: datetime, schedule_id, callback_url)`.
  - `ChronosNas(registry, lifecycle, signer, *, portal_url, agent_for_token: Callable[[str], AgentRuntime | None], http_post: HttpPost, retry_delay_s=5.0, max_attempts=24, wake_timeout_s=120.0)` with `armed_for(agent_id) -> list[ArmedJob]` (sorted by `fire_at`), `async fire(job) -> None`, `add_routes(app)`: `POST /api/agent-cron/provision`, `POST /api/agent-cron/cancel`, `GET /api/agent-cron/list`, `GET /.well-known/jwks.json`.

Behaviour (spec "Cron (Chronos)"):
- Bearer → agent via `agent_for_token`; unknown → `401 {"error":"invalid_client"}`... **No**: Hermes treats `403 invalid_client` as "fall back to built-in ticker forever". Use `401 {"error":"unauthorized"}` for unknown tokens.
- Provision upserts by `(agent_id, job_id)`; replaces the timer; never cancels a job that is currently firing.
- Fire: `ensure_awake(agent, f"cron {job_id}")`, wait for `running` (`wake_timeout_s`), then POST `{callback_url}/api/cron/fire` body `{"job_id","fire_at"}` with a fresh JWT per attempt; 200/202 → done; 400/401/403/404 → log error, stop; else (503, transport error) → sleep `retry_delay_s`, retry up to `max_attempts`.
- After the fire the arm is removed **only if** it is still the same `schedule_id` (Hermes may already have re-provisioned).
- Events: `cron.provision`, `cron.cancel`, `cron.fire` (due), `cron.fired` (accepted), `error`.

- [ ] **Step 1: Write failing tests**

`tests/unit/test_chronos.py`:
```python
import asyncio
from datetime import UTC, datetime, timedelta

import jwt
import pytest
from aiohttp import web

from mhg.chronos import ChronosNas, JwtSigner
from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineStatus
from mhg.machines.fake import FakeDriver
from mhg.registry import Registry, State

PORTAL = "http://host.docker.internal:8080"
TOKENS = {"tok-a": "agent-a", "tok-b": "agent-b"}


class RecordingPost:
    def __init__(self, statuses):
        self.statuses = list(statuses)
        self.calls = []

    async def __call__(self, url, bearer, body):
        self.calls.append((url, bearer, body))
        status = self.statuses.pop(0)
        if isinstance(status, Exception):
            raise status
        return status


@pytest.fixture
async def env(aiohttp_client, agent_configs, tmp_path):
    registry = Registry(agent_configs)
    driver = FakeDriver({"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.SUSPENDED})
    lifecycle = Lifecycle(registry, driver, wake_timeout_s=2)
    await lifecycle.sync_from_machines()
    signer = JwtSigner.load_or_create(tmp_path / "jwt.pem")
    post = RecordingPost([202])
    nas = ChronosNas(
        registry, lifecycle, signer, portal_url=PORTAL,
        agent_for_token=lambda t: registry.find(TOKENS.get(t, "")),
        http_post=post, retry_delay_s=0.01, max_attempts=3, wake_timeout_s=2,
    )
    app = web.Application()
    nas.add_routes(app)
    client = await aiohttp_client(app)
    return registry, driver, nas, post, signer, client


def provision_body(job_id, fire_at):
    return {"job_id": job_id, "fire_at": fire_at.isoformat(),
            "agent_callback_url": "http://127.0.0.1:18641",
            "dedup_key": f"{job_id}:{fire_at.isoformat()}"}


async def test_provision_list_cancel_are_scoped_to_the_calling_agent(env):
    _, _, nas, _, _, client = env
    later = datetime.now(UTC) + timedelta(hours=1)
    auth_a = {"Authorization": "Bearer tok-a"}
    resp = await client.post("/api/agent-cron/provision", json=provision_body("j1", later), headers=auth_a)
    assert resp.status == 200 and (await resp.json())["schedule_id"]
    again = await client.post("/api/agent-cron/provision", json=provision_body("j1", later), headers=auth_a)
    assert again.status == 200 and len(nas.armed_for("agent-a")) == 1  # upsert, no duplicate
    listed = await (await client.get("/api/agent-cron/list", headers=auth_a)).json()
    assert [j["job_id"] for j in listed["armed"]] == ["j1"]
    listed_b = await (await client.get("/api/agent-cron/list", headers={"Authorization": "Bearer tok-b"})).json()
    assert listed_b == {"armed": []}
    assert (await client.post("/api/agent-cron/cancel", json={"job_id": "j1"}, headers=auth_a)).status == 200
    assert (await client.post("/api/agent-cron/cancel", json={"job_id": "j1"}, headers=auth_a)).status == 200
    assert nas.armed_for("agent-a") == []
    assert (await client.get("/api/agent-cron/list", headers={"Authorization": "Bearer nope"})).status == 401


async def test_due_job_wakes_only_its_agent_and_fires_with_valid_jwt(env):
    registry, driver, nas, post, signer, client = env
    soon = datetime.now(UTC) + timedelta(milliseconds=100)
    await client.post("/api/agent-cron/provision", json=provision_body("j1", soon),
                      headers={"Authorization": "Bearer tok-a"})
    agent = registry.get("agent-a")
    for _ in range(50):
        if driver.calls:
            break
        await asyncio.sleep(0.05)
    assert driver.calls == [("resume", "agent-a")]
    registry.set_state(agent, State.RUNNING, "relay connected")  # what the relay does on hello
    for _ in range(50):
        if post.calls:
            break
        await asyncio.sleep(0.05)
    url, bearer, body = post.calls[0]
    assert url == "http://127.0.0.1:18641/api/cron/fire" and body["job_id"] == "j1"
    jwks = await (await client.get("/.well-known/jwks.json")).json()
    key = jwt.PyJWK(jwks["keys"][0]).key
    claims = jwt.decode(bearer, key, algorithms=["RS256"], audience="agent:agent-a", issuer=PORTAL)
    assert claims["purpose"] == "cron_fire"
    assert registry.get("agent-b").state == State.SUSPENDED
    await asyncio.sleep(0.05)
    assert nas.armed_for("agent-a") == []


async def test_fire_retries_on_503_and_transport_errors(env):
    registry, _, nas, post, _, _ = env
    agent = registry.get("agent-a")
    registry.set_state(agent, State.RUNNING, "test")
    post.statuses = [503, OSError("refused"), 202]
    from mhg.chronos import ArmedJob
    await nas.fire(ArmedJob("agent-a", "j9", datetime.now(UTC), "s1", "http://127.0.0.1:18641"))
    assert len(post.calls) == 3
    assert registry.events[-1].kind == "cron.fired"


async def test_fire_stops_on_401(env):
    registry, _, nas, post, _, _ = env
    registry.set_state(registry.get("agent-a"), State.RUNNING, "test")
    post.statuses = [401]
    from mhg.chronos import ArmedJob
    await nas.fire(ArmedJob("agent-a", "j9", datetime.now(UTC), "s1", "http://127.0.0.1:18641"))
    assert len(post.calls) == 1 and registry.events[-1].kind == "error"
```

- [ ] **Step 2: Run — expect FAIL**

- [ ] **Step 3: Implement** `src/mhg/chronos.py`:
```python
"""Fake NAS for the Hermes Chronos managed-cron contract.

Hermes arms one one-shot per job (provision); at fire_at we wake the agent if needed and
call its /api/cron/fire with a short-lived RS256 JWT it verifies against our JWKS."""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import aiohttp
import jwt
from aiohttp import web
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from mhg.lifecycle import Lifecycle
from mhg.registry import AgentRuntime, Registry, State

HttpPost = Callable[[str, str, dict], Awaitable[int]]
_DONE = {200, 202}
_FATAL = {400, 401, 403, 404}


class JwtSigner:
    KID = "mhg-1"

    def __init__(self, private_key: rsa.RSAPrivateKey) -> None:
        self._key = private_key

    @classmethod
    def load_or_create(cls, path: Path) -> JwtSigner:
        if path.exists():
            return cls(serialization.load_pem_private_key(path.read_bytes(), password=None))
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        path.write_bytes(key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ))
        path.chmod(0o600)
        return cls(key)

    def jwks(self) -> dict:
        jwk = json.loads(RSAAlgorithm.to_jwk(self._key.public_key()))
        jwk.update(kid=self.KID, alg="RS256", use="sig")
        return {"keys": [jwk]}

    def mint(self, *, issuer: str, audience: str, ttl_s: int = 120, now: int | None = None) -> str:
        issued = int(now if now is not None else time.time())
        claims = {"iss": issuer, "aud": audience, "purpose": "cron_fire",
                  "iat": issued, "nbf": issued, "exp": issued + ttl_s}
        return jwt.encode(claims, self._key, algorithm="RS256", headers={"kid": self.KID})


@dataclass
class ArmedJob:
    agent_id: str
    job_id: str
    fire_at: datetime
    schedule_id: str
    callback_url: str
    firing: bool = False
    task: asyncio.Task | None = field(default=None, repr=False)


def _parse_fire_at(text: str) -> datetime:
    moment = datetime.fromisoformat(text)
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


class ChronosNas:
    def __init__(
        self,
        registry: Registry,
        lifecycle: Lifecycle,
        signer: JwtSigner,
        *,
        portal_url: str,
        agent_for_token: Callable[[str], AgentRuntime | None],
        http_post: HttpPost,
        retry_delay_s: float = 5.0,
        max_attempts: int = 24,
        wake_timeout_s: float = 120.0,
    ) -> None:
        self._registry = registry
        self._lifecycle = lifecycle
        self._signer = signer
        self._portal_url = portal_url
        self._agent_for_token = agent_for_token
        self._http_post = http_post
        self._retry_delay_s = retry_delay_s
        self._max_attempts = max_attempts
        self._wake_timeout_s = wake_timeout_s
        self._armed: dict[tuple[str, str], ArmedJob] = {}

    def armed_for(self, agent_id: str) -> list[ArmedJob]:
        jobs = [job for (owner, _), job in self._armed.items() if owner == agent_id]
        return sorted(jobs, key=lambda job: job.fire_at)

    def add_routes(self, app: web.Application) -> None:
        app.router.add_post("/api/agent-cron/provision", self._provision)
        app.router.add_post("/api/agent-cron/cancel", self._cancel)
        app.router.add_get("/api/agent-cron/list", self._list)
        app.router.add_get("/.well-known/jwks.json", self._jwks)

    def _caller(self, request: web.Request) -> AgentRuntime:
        token = request.headers.get("Authorization", "").removeprefix("Bearer ").strip()
        agent = self._agent_for_token(token)
        if agent is None:
            raise web.HTTPUnauthorized(text='{"error":"unauthorized"}', content_type="application/json")
        return agent

    async def _provision(self, request: web.Request) -> web.Response:
        agent = self._caller(request)
        body = await request.json()
        job = ArmedJob(agent.id, body["job_id"], _parse_fire_at(body["fire_at"]),
                       uuid.uuid4().hex, body["agent_callback_url"])
        self._disarm(agent.id, job.job_id)
        self._armed[(agent.id, job.job_id)] = job
        job.task = asyncio.create_task(self._fire_when_due(job))
        self._registry.log(agent.id, "cron.provision", f"{job.job_id} @ {job.fire_at.isoformat()}")
        return web.json_response({"schedule_id": job.schedule_id})

    async def _cancel(self, request: web.Request) -> web.Response:
        agent = self._caller(request)
        job_id = (await request.json())["job_id"]
        if self._disarm(agent.id, job_id):
            self._registry.log(agent.id, "cron.cancel", job_id)
        return web.json_response({"ok": True})

    async def _list(self, request: web.Request) -> web.Response:
        agent = self._caller(request)
        armed = [{"job_id": j.job_id, "fire_at": j.fire_at.isoformat(), "schedule_id": j.schedule_id}
                 for j in self.armed_for(agent.id)]
        return web.json_response({"armed": armed})

    async def _jwks(self, _: web.Request) -> web.Response:
        return web.json_response(self._signer.jwks())

    def _disarm(self, agent_id: str, job_id: str) -> bool:
        job = self._armed.pop((agent_id, job_id), None)
        if job and job.task and not job.firing:
            job.task.cancel()
        return job is not None

    async def _fire_when_due(self, job: ArmedJob) -> None:
        delay = (job.fire_at - datetime.now(UTC)).total_seconds()
        if delay > 0:
            await asyncio.sleep(delay)
        job.firing = True
        try:
            await self.fire(job)
        finally:
            key = (job.agent_id, job.job_id)
            if self._armed.get(key) is job:
                del self._armed[key]

    async def fire(self, job: ArmedJob) -> None:
        agent = self._registry.get(job.agent_id)
        self._registry.log(agent.id, "cron.fire", f"{job.job_id} due")
        self._lifecycle.ensure_awake(agent, f"cron {job.job_id}")
        if not await self._registry.wait_for_state(agent, State.RUNNING, self._wake_timeout_s):
            self._registry.log(agent.id, "error", f"cron {job.job_id}: agent not running, trying anyway")
        await self._post_fire(agent, job)

    async def _post_fire(self, agent: AgentRuntime, job: ArmedJob) -> None:
        url = job.callback_url.rstrip("/") + "/api/cron/fire"
        body = {"job_id": job.job_id, "fire_at": job.fire_at.isoformat()}
        for attempt in range(1, self._max_attempts + 1):
            token = self._signer.mint(issuer=self._portal_url, audience=f"agent:{agent.id}")
            try:
                status = await self._http_post(url, token, body)
            except (OSError, aiohttp.ClientError, TimeoutError) as exc:
                status, detail = None, str(exc) or type(exc).__name__
            else:
                detail = str(status)
            if status in _DONE:
                self._registry.log(agent.id, "cron.fired", f"{job.job_id} → {status}")
                return
            if status in _FATAL:
                self._registry.log(agent.id, "error", f"cron {job.job_id} refused: {status}")
                return
            self._registry.log(agent.id, "cron.retry", f"{job.job_id} attempt {attempt}: {detail}")
            await asyncio.sleep(self._retry_delay_s)
        self._registry.log(agent.id, "error", f"cron {job.job_id}: gave up")
```

- [ ] **Step 4: Run — expect PASS**: `uv run pytest tests/unit -q && uv run ruff check .`
- [ ] **Step 5: Commit** — `git commit -m "feat: add Chronos fake NAS with JWT-signed cron fires"`

---

### Task 7: TLS, app wiring and `mhg` entry point

**Files:**
- Create: `src/mhg/tls.py`, `src/mhg/app.py`, `tests/unit/test_tls.py`, `tests/unit/test_app.py`

**Interfaces:**
- Consumes: everything above.
- Produces:
  - `TlsFiles(ca_cert, server_cert, server_key, ca_bundle)` (Paths); `ensure_tls(state_dir, hostnames=("host.docker.internal","localhost"), ip_addresses=("127.0.0.1",)) -> TlsFiles` (idempotent; reuses existing files); `server_ssl_context(files) -> ssl.SSLContext`.
  - `Services` dataclass (`registry, lifecycle, relay, chronos, channel, transcripts, driver`); `build_services(settings, driver, http_post) -> Services`; `build_http_app(settings, services) -> web.Application`; `build_https_app(settings, services) -> web.Application`; `async serve(settings, driver, host="0.0.0.0") -> None`; `main(argv=None)` (args `--agents agents.yaml --state-dir .mhg --mode pause|stop --host 0.0.0.0`).
- CA bundle = `/etc/ssl/certs/ca-certificates.crt` (if present) + our CA. **Python 3.13 (Hermes) verifies with `VERIFY_X509_STRICT`**: the CA must have `BasicConstraints(ca=True)` critical, `KeyUsage(key_cert_sign, crl_sign)` critical and a `SubjectKeyIdentifier`; the leaf must have SAN, `AuthorityKeyIdentifier`, `SubjectKeyIdentifier`, `ExtendedKeyUsage(SERVER_AUTH)`, `KeyUsage(digital_signature, key_encipherment)`.

- [ ] **Step 1: Write failing tests**

`tests/unit/test_tls.py`:
```python
from mhg.tls import ensure_tls, server_ssl_context


def test_ensure_tls_is_idempotent_and_bundles_the_ca(tmp_path):
    files = ensure_tls(tmp_path)
    first = files.server_cert.read_bytes()
    assert ensure_tls(tmp_path).server_cert.read_bytes() == first
    assert server_ssl_context(files)
    assert files.ca_cert.read_text() in files.ca_bundle.read_text()
```
(The real handshake, with `VERIFY_X509_STRICT`, is checked in `test_app.py`.)

`tests/unit/test_app.py` — the whole meta gateway in-process with `FakeDriver` and a scripted Hermes:
```python
import asyncio
import ssl
from pathlib import Path

import aiohttp
from aiohttp.test_utils import TestServer

from mhg.app import build_http_app, build_https_app, build_services
from mhg.config import NOUS, RELAY, WAKE, AgentConfig, Settings
from mhg.machines.base import MachineStatus
from mhg.machines.fake import FakeDriver
from mhg.registry import State
from mhg.tls import ensure_tls, server_ssl_context
from tests.unit.fake_hermes import FakeHermes


def settings(tmp_path: Path) -> Settings:
    agents = (AgentConfig("agent-a", "bot-a", "alice", 18641), AgentConfig("agent-b", "bot-b", "bob", 18642))
    return Settings(agents=agents, master_key=b"m" * 32, state_dir=tmp_path)


async def no_post(url, bearer, body):
    return 202


async def test_message_wakes_target_then_idle_sleep(aiohttp_client, tmp_path):
    s = settings(tmp_path)
    driver = FakeDriver({"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.SUSPENDED})
    services = build_services(s, driver, no_post)
    await services.lifecycle.sync_from_machines()
    http = await aiohttp_client(build_http_app(s, services))
    tls = ensure_tls(tmp_path)
    https = TestServer(build_https_app(s, services))
    await https.start_server(ssl=server_ssl_context(tls))

    resp = await http.post("/api/channel/messages", json={"bot_id": "bot-a", "user_id": "alice", "text": "hey"})
    assert resp.status == 202
    await asyncio.sleep(0.05)  # let the wake task run
    assert driver.calls == [("resume", "agent-a")]

    hermes = FakeHermes(http, "agent-a", s.secret("agent-a", RELAY), "bot-a")
    await hermes.connect()
    await hermes.handshake()
    replayed = await hermes.recv()
    await hermes.send({"type": "inbound_ack", "bufferId": replayed["bufferId"]})
    await hermes.send({"type": "outbound", "requestId": "r1",
                       "action": {"op": "send", "chat_id": "alice", "content": "[agent-a] reçu : hey"}})
    await hermes.recv()
    transcript = await (await http.get("/api/channel/transcript?bot_id=bot-a&user_id=alice")).json()
    assert [m["sender"] for m in transcript["messages"]] == ["user", "agent"]

    await hermes.send({"type": "going_idle"})
    await hermes.recv()
    ctx = ssl.create_default_context(cafile=str(tls.ca_cert))
    ctx.verify_flags |= ssl.VERIFY_X509_STRICT  # Hermes runs Python 3.13, strict by default
    token = s.secret("agent-a", WAKE)
    async with aiohttp.ClientSession() as session:
        url = f"https://localhost:{https.port}/sleep/agent-a?token={token}"
        async with session.post(url, ssl=ctx) as sleep:
            assert sleep.status == 200
    assert services.registry.get("agent-a").state == State.SUSPENDED
    assert services.registry.get("agent-b").state == State.SUSPENDED
    await https.close()

    nas = await http.get("/api/agent-cron/list", headers={"Authorization": f"Bearer {s.secret('agent-a', NOUS)}"})
    assert (await nas.json()) == {"armed": []}
    assert (await http.get("/api/admin/state")).status == 200
```

- [ ] **Step 2: Run — expect FAIL**

- [ ] **Step 3: Implement**

`src/mhg/tls.py`:
```python
"""Local CA + server certificate for the https sleep/wake endpoints (Hermes requires https)."""

from __future__ import annotations

import datetime as dt
import ipaddress
import ssl
from dataclasses import dataclass
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

SYSTEM_BUNDLE = Path("/etc/ssl/certs/ca-certificates.crt")
_VALIDITY = dt.timedelta(days=365)


@dataclass(frozen=True)
class TlsFiles:
    ca_cert: Path
    server_cert: Path
    server_key: Path
    ca_bundle: Path


def ensure_tls(
    state_dir: Path,
    hostnames: tuple[str, ...] = ("host.docker.internal", "localhost"),
    ip_addresses: tuple[str, ...] = ("127.0.0.1",),
) -> TlsFiles:
    tls_dir = state_dir / "tls"
    files = TlsFiles(tls_dir / "ca.pem", tls_dir / "server.pem", tls_dir / "server.key",
                     tls_dir / "ca-bundle.pem")
    if all(path.exists() for path in vars(files).values()):
        return files
    tls_dir.mkdir(parents=True, exist_ok=True)
    ca_key, ca_cert = _make_ca()
    key, cert = _make_server_cert(ca_key, ca_cert, hostnames, ip_addresses)
    files.ca_cert.write_bytes(_pem(ca_cert))
    files.server_cert.write_bytes(_pem(cert))
    files.server_key.write_bytes(key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    files.server_key.chmod(0o600)
    system = SYSTEM_BUNDLE.read_bytes() if SYSTEM_BUNDLE.exists() else b""
    files.ca_bundle.write_bytes(system + b"\n" + _pem(ca_cert))
    return files


def server_ssl_context(files: TlsFiles) -> ssl.SSLContext:
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    context.load_cert_chain(files.server_cert, files.server_key)
    return context


def _pem(cert: x509.Certificate) -> bytes:
    return cert.public_bytes(serialization.Encoding.PEM)


def _builder(subject: x509.Name, issuer: x509.Name, public_key) -> x509.CertificateBuilder:
    now = dt.datetime.now(dt.UTC)
    return (x509.CertificateBuilder()
            .subject_name(subject).issuer_name(issuer).public_key(public_key)
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - dt.timedelta(minutes=5)).not_valid_after(now + _VALIDITY)
            .add_extension(x509.SubjectKeyIdentifier.from_public_key(public_key), critical=False))


def _make_ca():
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "mhg local CA")])
    usage = x509.KeyUsage(digital_signature=False, content_commitment=False, key_encipherment=False,
                          data_encipherment=False, key_agreement=False, key_cert_sign=True,
                          crl_sign=True, encipher_only=False, decipher_only=False)
    cert = (_builder(name, name, key.public_key())
            .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
            .add_extension(usage, critical=True)
            .sign(key, hashes.SHA256()))
    return key, cert


def _make_server_cert(ca_key, ca_cert, hostnames, ip_addresses):
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, hostnames[0])])
    san = [x509.DNSName(h) for h in hostnames] + [x509.IPAddress(ipaddress.ip_address(i)) for i in ip_addresses]
    usage = x509.KeyUsage(digital_signature=True, content_commitment=False, key_encipherment=True,
                          data_encipherment=False, key_agreement=False, key_cert_sign=False,
                          crl_sign=False, encipher_only=False, decipher_only=False)
    ca_ski = ca_cert.extensions.get_extension_for_class(x509.SubjectKeyIdentifier).value
    cert = (_builder(name, ca_cert.subject, key.public_key())
            .add_extension(x509.SubjectAlternativeName(san), critical=False)
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(usage, critical=True)
            .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
            .add_extension(x509.AuthorityKeyIdentifier.from_issuer_subject_key_identifier(ca_ski),
                           critical=False)
            .sign(ca_key, hashes.SHA256()))
    return key, cert
```

`src/mhg/app.py`:
```python
"""Wires the meta gateway together and serves it on two listeners (http + https)."""

from __future__ import annotations

import argparse
import asyncio
import logging
from dataclasses import dataclass
from pathlib import Path

import aiohttp
from aiohttp import web

from mhg.admin import add_admin_routes
from mhg.channel import ChannelService
from mhg.chronos import ChronosNas, HttpPost, JwtSigner
from mhg.config import NOUS, RELAY, WAKE, Settings, load_settings
from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineDriver
from mhg.machines.docker import DockerDriver
from mhg.registry import Registry
from mhg.relay import RelayHub
from mhg.tls import ensure_tls, server_ssl_context
from mhg.transcripts import Transcripts


@dataclass
class Services:
    registry: Registry
    lifecycle: Lifecycle
    relay: RelayHub
    chronos: ChronosNas
    channel: ChannelService
    transcripts: Transcripts
    driver: MachineDriver


def build_services(settings: Settings, driver: MachineDriver, http_post: HttpPost) -> Services:
    registry = Registry(settings.agents)
    lifecycle = Lifecycle(registry, driver)
    transcripts = Transcripts()
    relay_secrets = {a.id: settings.secret(a.id, RELAY) for a in settings.agents}
    relay = RelayHub(registry, lifecycle, transcripts, secret_for=relay_secrets.get)
    agent_by_token = {settings.secret(a.id, NOUS): a.id for a in settings.agents}
    chronos = ChronosNas(
        registry, lifecycle, JwtSigner.load_or_create(settings.state_dir / "jwt.pem"),
        portal_url=settings.portal_url,
        agent_for_token=lambda token: registry.find(agent_by_token.get(token, "")),
        http_post=http_post,
    )
    channel = ChannelService(registry, relay, transcripts)
    return Services(registry, lifecycle, relay, chronos, channel, transcripts, driver)


def build_http_app(settings: Settings, services: Services) -> web.Application:
    app = web.Application()
    services.relay.add_routes(app)
    services.chronos.add_routes(app)
    services.channel.add_routes(app)
    add_admin_routes(app, services.registry, services.lifecycle, services.relay,
                     services.driver, services.chronos.armed_for)
    return app


def build_https_app(settings: Settings, services: Services) -> web.Application:
    app = web.Application()
    services.lifecycle.add_routes(app, token_for=lambda agent_id: settings.secret(agent_id, WAKE))
    return app


def _json_poster(session: aiohttp.ClientSession) -> HttpPost:
    async def post(url: str, bearer: str, body: dict) -> int:
        async with session.post(url, json=body, headers={"Authorization": f"Bearer {bearer}"},
                                timeout=aiohttp.ClientTimeout(total=15)) as response:
            return response.status

    return post


async def serve(settings: Settings, driver: MachineDriver, host: str = "0.0.0.0") -> None:
    tls = ensure_tls(settings.state_dir)
    async with aiohttp.ClientSession() as session:
        services = build_services(settings, driver, _json_poster(session))
        await services.lifecycle.sync_from_machines()
        runners = []
        for app, port, ssl_context in (
            (build_http_app(settings, services), settings.http_port, None),
            (build_https_app(settings, services), settings.https_port, server_ssl_context(tls)),
        ):
            runner = web.AppRunner(app)
            await runner.setup()
            await web.TCPSite(runner, host, port, ssl_context=ssl_context).start()
            runners.append(runner)
        logging.info("meta gateway up: http://localhost:%s/admin", settings.http_port)
        try:
            await asyncio.Event().wait()
        finally:
            for runner in runners:
                await runner.cleanup()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="mhg", description="Meta Hermes Gateway POC")
    parser.add_argument("--agents", type=Path, default=Path("agents.yaml"))
    parser.add_argument("--state-dir", type=Path, default=Path(".mhg"))
    parser.add_argument("--mode", choices=["pause", "stop"], default="pause")
    parser.add_argument("--host", default="0.0.0.0")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = load_settings(args.agents, args.state_dir)
    asyncio.run(serve(settings, DockerDriver(mode=args.mode), host=args.host))
```

- [ ] **Step 4: Run — expect PASS**: `uv run pytest tests/unit -q && uv run ruff check .`
- [ ] **Step 5: Manual smoke**: `timeout 5 uv run mhg; curl -s localhost:8080/api/admin/state` in a second shell while it runs (agents show `absent`/`stopped` since no container exists yet).
- [ ] **Step 6: Commit** — `git commit -m "feat: wire meta gateway app with http and https listeners"`

---

### Task 8: Fake LLM, fleet launcher, and a real-Hermes smoke test

This task validates the spec's assumptions against the real image. **Facts from `/tmp/hermes-agent` and the running container win**: fix the templates/env (not the design) when they differ, and record each deviation in `README.md` under "Hermes wiring notes".

**Files:**
- Create: `fake_llm/server.py`, `fake_llm/Dockerfile`, `deploy/templates/config.yaml.tmpl`, `deploy/templates/auth.json.tmpl`, `scripts/fleet.py`, `tests/unit/test_fake_llm.py`, `tests/unit/test_fleet.py`

**Interfaces:**
- Consumes: `load_settings`, `Settings.secret`, purposes (T1); `container_name` (T2); `ensure_tls` (T7).
- Produces: `scripts/fleet.py` CLI: `uv run python scripts/fleet.py up [--idle-minutes 0.5] [--only agent-a]` and `down`; functions `render_home(settings, agent, idle_minutes) -> Path`, `agent_env(settings, agent) -> dict[str, str]`.

- [ ] **Step 1: Fake LLM test (fails first)**

`tests/unit/test_fake_llm.py`:
```python
import json

from fake_llm.server import build_app


async def test_streams_a_reply_naming_the_model(aiohttp_client):
    client = await aiohttp_client(build_app())
    body = {"model": "agent-b", "stream": True,
            "messages": [{"role": "system", "content": "x"},
                         {"role": "user", "content": [{"type": "text", "text": "bonjour"}]}]}
    resp = await client.post("/v1/chat/completions", json=body)
    chunks = [json.loads(line[6:]) for line in (await resp.text()).splitlines()
              if line.startswith("data: ") and line != "data: [DONE]"]
    text = "".join(c["choices"][0]["delta"].get("content") or "" for c in chunks)
    assert text == "[agent-b] reçu : bonjour"
    assert chunks[-1]["choices"][0]["finish_reason"] == "stop"


async def test_non_streaming_and_models(aiohttp_client):
    client = await aiohttp_client(build_app())
    resp = await client.post("/v1/chat/completions",
                             json={"model": "agent-a", "messages": [{"role": "user", "content": "yo"}]})
    assert (await resp.json())["choices"][0]["message"]["content"] == "[agent-a] reçu : yo"
    assert (await client.get("/v1/models")).status == 200
```
Add `fake_llm/__init__.py` (empty) so the import works.

- [ ] **Step 2: Implement** `fake_llm/server.py`:
```python
"""Deterministic OpenAI-compatible chat server: replies "[<model>] reçu : <last user text>"."""

from __future__ import annotations

import json
import time
import uuid

from aiohttp import web

MAX_ECHO = 300


def _text_of(content) -> str:
    if isinstance(content, list):
        return " ".join(part.get("text", "") for part in content if isinstance(part, dict))
    return str(content or "")


def reply_for(body: dict) -> str:
    users = [m for m in body.get("messages", []) if m.get("role") == "user"]
    last = _text_of(users[-1]["content"]) if users else ""
    return f"[{body.get('model', '?')}] reçu : {last.strip()[:MAX_ECHO]}"


def _chunk(cid: str, model: str, delta: dict, finish: str | None = None) -> str:
    payload = {"id": cid, "object": "chat.completion.chunk", "created": int(time.time()),
               "model": model, "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
    return f"data: {json.dumps(payload)}\n\n"


async def completions(request: web.Request) -> web.StreamResponse:
    body = await request.json()
    model, text, cid = body.get("model", "?"), reply_for(body), f"chatcmpl-{uuid.uuid4().hex}"
    if not body.get("stream"):
        return web.json_response({
            "id": cid, "object": "chat.completion", "created": int(time.time()), "model": model,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": text},
                         "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
        })
    response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
    await response.prepare(request)
    for delta, finish in (({"role": "assistant"}, None), ({"content": text}, None), ({}, "stop")):
        await response.write(_chunk(cid, model, delta, finish).encode())
    await response.write(b"data: [DONE]\n\n")
    await response.write_eof()
    return response


async def models(_: web.Request) -> web.Response:
    return web.json_response({"object": "list", "data": [{"id": "fake", "object": "model"}]})


def build_app() -> web.Application:
    app = web.Application()
    app.router.add_post("/v1/chat/completions", completions)
    app.router.add_get("/v1/models", models)
    return app


if __name__ == "__main__":
    web.run_app(build_app(), port=8000)
```

`fake_llm/Dockerfile`:
```dockerfile
FROM python:3.12-slim
RUN pip install --no-cache-dir "aiohttp>=3.10"
COPY server.py /app/server.py
CMD ["python", "/app/server.py"]
```

Run `uv run pytest tests/unit/test_fake_llm.py -q` — PASS.

- [ ] **Step 3: Templates**

`deploy/templates/config.yaml.tmpl` (string.Template; keys to be confirmed in Step 5):
```yaml
model:
  provider: custom
  base_url: http://fake-llm:8000/v1
  default: ${agent_id}
  api_key: fake
  context_length: 128000
nous:
  keepalive_interval_seconds: 0
gateway:
  scale_to_zero:
    idle_timeout_minutes: ${idle_minutes}
cron:
  provider: chronos
  chronos:
    portal_url: ${portal_url}
    callback_url: http://127.0.0.1:${api_port}
    expected_audience: agent:${agent_id}
    nas_jwks_url: ${portal_url}/.well-known/jwks.json
```

`deploy/templates/auth.json.tmpl`:
```json
{"version": 1, "providers": {"nous": {"access_token": "${nous_token}", "expires_at": "2099-01-01T00:00:00+00:00"}}}
```

- [ ] **Step 4: Fleet launcher with a unit test for the pure parts**

`tests/unit/test_fleet.py`:
```python
import json
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from fleet import agent_env, render_home  # noqa: E402

from mhg.config import NOUS, RELAY, WAKE, AgentConfig, Settings  # noqa: E402


def test_render_home_and_env(tmp_path):
    agent = AgentConfig("agent-a", "bot-a", "alice", 18641)
    settings = Settings(agents=(agent,), master_key=b"m" * 32, state_dir=tmp_path)
    home = render_home(settings, agent, idle_minutes=0.5)
    config = yaml.safe_load((home / "config.yaml").read_text())
    assert config["model"]["default"] == "agent-a"
    assert config["cron"]["chronos"]["expected_audience"] == "agent:agent-a"
    auth = json.loads((home / "auth.json").read_text())
    assert auth["providers"]["nous"]["access_token"] == settings.secret("agent-a", NOUS)
    env = agent_env(settings, agent)
    assert env["GATEWAY_RELAY_SECRET"] == settings.secret("agent-a", RELAY)
    assert env["GATEWAY_RELAY_SLEEP_URL"].startswith("https://host.docker.internal:8443/sleep/agent-a?token=")
    assert settings.secret("agent-a", WAKE) in env["GATEWAY_RELAY_WAKE_URL"]
    assert json.loads(env["GATEWAY_RELAY_BOT_IDS"]) == {"telegram": {"botId": "bot-a"}}
```

`scripts/fleet.py`:
```python
"""Start/stop the POC fleet: fake LLM + one Hermes container per agent (agents.yaml)."""

from __future__ import annotations

import argparse
import json
import shutil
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
LLM_IMAGE, LLM_NAME, NETWORK = "mhg-fake-llm", "mhg-fake-llm", "mhg"
CA_BUNDLE_IN_CONTAINER = "/opt/mhg/ca-bundle.pem"


def render_home(settings: Settings, agent: AgentConfig, idle_minutes: float) -> Path:
    home = settings.state_dir / "agents" / agent.id
    home.mkdir(parents=True, exist_ok=True)
    values = {
        "agent_id": agent.id, "api_port": agent.api_port, "idle_minutes": idle_minutes,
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
        "HERMES_SCALE_TO_ZERO": "1",
        "GATEWAY_RELAY_SLEEP_URL": f"{https}/sleep/{agent.id}?token={wake_token}",
        "GATEWAY_RELAY_WAKE_URL": f"{https}/wake/{agent.id}?token={wake_token}",
        "API_SERVER_KEY": settings.secret(agent.id, API),
        "API_SERVER_HOST": "0.0.0.0",
        "SSL_CERT_FILE": CA_BUNDLE_IN_CONTAINER,
    }


def _remove(client, name: str) -> None:
    try:
        client.containers.get(name).remove(force=True)
    except NotFound:
        pass


def up(settings: Settings, idle_minutes: float, only: str | None) -> None:
    client = docker.from_env()
    tls = ensure_tls(settings.state_dir)
    if not client.networks.list(names=[NETWORK]):
        client.networks.create(NETWORK, driver="bridge")
    client.images.build(path=str(ROOT / "fake_llm"), tag=LLM_IMAGE, rm=True)
    _remove(client, LLM_NAME)
    client.containers.run(LLM_IMAGE, name=LLM_NAME, network=NETWORK, detach=True,
                          hostname="fake-llm")
    for agent in settings.agents:
        if only and agent.id != only:
            continue
        home = render_home(settings, agent, idle_minutes)
        _remove(client, container_name(agent.id))
        client.containers.run(
            HERMES_IMAGE, ["gateway", "run"], name=container_name(agent.id), detach=True,
            network=NETWORK, environment=agent_env(settings, agent),
            extra_hosts={"host.docker.internal": "host-gateway"},
            ports={"8642/tcp": ("127.0.0.1", agent.api_port)},
            volumes={str(home.resolve()): {"bind": "/opt/data", "mode": "rw"},
                     str(tls.ca_bundle.resolve()): {"bind": CA_BUNDLE_IN_CONTAINER, "mode": "ro"}},
        )
        print(f"started {container_name(agent.id)}")


def down(settings: Settings) -> None:
    client = docker.from_env()
    for name in [LLM_NAME, *(container_name(a.id) for a in settings.agents)]:
        _remove(client, name)
    for network in client.networks.list(names=[NETWORK]):
        network.remove()
    shutil.rmtree(settings.state_dir / "agents", ignore_errors=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["up", "down"])
    parser.add_argument("--agents", type=Path, default=ROOT / "agents.yaml")
    parser.add_argument("--state-dir", type=Path, default=ROOT / ".mhg")
    parser.add_argument("--idle-minutes", type=float, default=0.5)
    parser.add_argument("--only", help="start a single agent")
    args = parser.parse_args()
    settings = load_settings(args.agents, args.state_dir)
    if args.command == "up":
        up(settings, args.idle_minutes, args.only)
    else:
        down(settings)


if __name__ == "__main__":
    main()
```
Note: the fake LLM container is reachable as `fake-llm` through a network alias — if `hostname=` is not enough for DNS, use `client.networks.get(NETWORK).connect(container, aliases=["fake-llm"])` or `networking_config`. Verify.

Run `uv run pytest tests/unit -q && uv run ruff check .` — PASS.

- [ ] **Step 5: Real-Hermes smoke (manual, one agent) and fix the wiring**

Terminal 1: `uv run mhg`. Terminal 2: `uv run python scripts/fleet.py up --only agent-a --idle-minutes 0.5`.
Check, in order, fixing templates/env/fleet (and noting each fix in README "Hermes wiring notes"):
1. `docker logs -f mhg-agent-a`: gateway boots, no config error (permissions on `/opt/data`? the entrypoint may drop to a non-root user — chown/`HERMES_UID` as needed).
2. Admin (`curl -s localhost:8080/api/admin/state`): agent-a `running`, `connected: true` (relay handshake OK). If containers cannot reach the host (`host.docker.internal:8080` refused): check firewall / bind address.
3. `curl -s -XPOST localhost:8080/api/channel/messages -H 'content-type: application/json' -d '{"bot_id":"bot-a","user_id":"alice","text":"bonjour"}'` then the transcript endpoint: an agent message containing `[agent-a] reçu : bonjour` appears. If Hermes replies with an error instead, inspect what the fake LLM received (`docker logs mhg-fake-llm`) and adapt `fake_llm/server.py` (keep its unit tests green).
4. Within ~90 s of silence: events show `going_idle` → `draining`, then `POST /sleep` → `suspended`; `docker inspect -f '{{.State.Status}}' mhg-agent-a` = `paused`. If the sleep never comes: check Hermes logs for "scale-to-zero" lines (arm conditions: relay-only messaging, wake URL, https sleep URL, TLS trust of our CA).
5. Send another message: agent resumes, buffered message delivered once, reply appears. Note the wake latency.
6. Cron: `docker exec mhg-agent-a hermes cron create "every 3m" "Dis bonjour" --deliver telegram:alice` (check `hermes cron create --help`; may need `-u` / `HERMES_HOME`). Admin shows an armed job (`cron.provision` event). If no provision arrives, check `cron.provider` resolution in Hermes logs (`is_available()` needs portal_url + callback_url + nous token in `auth.json`).
7. Let agent-a sleep; at fire time: `cron.fire` → wake → `cron.fired 202` → a new agent message in alice's transcript. If the fire returns 401, check JWT claims vs `cron.chronos.*` config. If delivery fails, try `--deliver relay:alice` or `--deliver telegram:alice` variants and record which works.
8. `uv run python scripts/fleet.py down`.

- [ ] **Step 6: Commit** — `git add fake_llm deploy scripts tests README.md && git commit -m "feat: add fake LLM, fleet launcher and Hermes wiring"`

---

### Task 9: E2E scenario suite, cron demo script, README

**Files:**
- Create: `scripts/cron_demo.py`, `tests/e2e/__init__.py`, `tests/e2e/test_lifecycle.py`; Modify: `README.md`

**Interfaces:**
- Consumes: `scripts/fleet.py up/down`, `mhg` CLI, HTTP APIs from Tasks 5–7, the working cron command found in Task 8.
- Produces: `uv run python scripts/cron_demo.py <agent_id> [--schedule "every 3m"]` (wakes the agent via `POST /api/admin/agents/<id>/wake`, waits for `running`, then `docker exec mhg-<id> hermes cron create … --deliver telegram:<owner>`); `uv run pytest -m e2e -s` runs the full scenario.

- [ ] **Step 1: `scripts/cron_demo.py`**
```python
"""Create a demo cron on one agent: wake it, then register the job through Hermes' CLI."""

from __future__ import annotations

import argparse
import json
import subprocess
import time
import urllib.request
from pathlib import Path

from mhg.config import load_settings
from mhg.machines.docker import container_name

ROOT = Path(__file__).resolve().parents[1]
API = "http://localhost:8080"


def _call(method: str, path: str) -> dict:
    request = urllib.request.Request(API + path, method=method)
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read())


def wait_running(agent_id: str, timeout_s: float = 180) -> None:
    _call("POST", f"/api/admin/agents/{agent_id}/wake")
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        agents = {a["id"]: a for a in _call("GET", "/api/admin/state")["agents"]}
        if agents[agent_id]["state"] == "running":
            return
        time.sleep(1)
    raise TimeoutError(f"{agent_id} not running after {timeout_s}s")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("agent_id")
    parser.add_argument("--schedule", default="every 3m")
    args = parser.parse_args()
    agent = next(a for a in load_settings(ROOT / "agents.yaml", ROOT / ".mhg").agents
                 if a.id == args.agent_id)
    wait_running(agent.id)
    command = ["docker", "exec", container_name(agent.id), "hermes", "cron", "create",
               args.schedule, f"Dis bonjour à {agent.owner}", "--deliver", f"telegram:{agent.owner}"]
    subprocess.run(command, check=True)


if __name__ == "__main__":
    main()
```
(Adjust the `docker exec` command to what Task 8 Step 6 proved works.)

- [ ] **Step 2: E2E suite** `tests/e2e/test_lifecycle.py` — black-box: starts `mhg` as a subprocess and the fleet, then drives HTTP only. Scenarios run in order in one module (shared fixture). Timeouts are generous: Hermes' idle watcher ticks every 30 s.
```python
"""End-to-end: 3 real Hermes containers behind the meta gateway. Slow (~10 min)."""

from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

pytestmark = pytest.mark.e2e
ROOT = Path(__file__).resolve().parents[2]
API = "http://localhost:8080"
AGENTS = ("agent-a", "agent-b", "agent-c")


def call(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(API + path, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read())


def agents() -> dict[str, dict]:
    return {a["id"]: a for a in call("GET", "/api/admin/state")[1]["agents"]}


def events() -> list[dict]:
    return call("GET", "/api/admin/state")[1]["events"]


def wait_until(predicate, timeout_s: float, what: str):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if result := predicate():
            return result
        time.sleep(1)
    pytest.fail(f"timeout after {timeout_s}s waiting for {what}; agents={agents()}")


def agent_messages(bot_id: str, user_id: str) -> list[str]:
    _, body = call("GET", f"/api/channel/transcript?bot_id={bot_id}&user_id={user_id}")
    return [m["text"] for m in body["messages"] if m["sender"] == "agent"]


def wake_events(agent_id: str, since: float) -> list[dict]:
    return [e for e in events() if e["agent_id"] == agent_id and e["kind"] == "wake" and e["at"] >= since]


@pytest.fixture(scope="module")
def fleet():
    gateway = subprocess.Popen([sys.executable, "-m", "mhg.app"], cwd=ROOT)
    try:
        wait_until(lambda: call("GET", "/api/admin/state")[0] == 200, 30, "meta gateway")
        subprocess.run([sys.executable, "scripts/fleet.py", "up", "--idle-minutes", "0.5"],
                       cwd=ROOT, check=True)
        yield
    finally:
        subprocess.run([sys.executable, "scripts/fleet.py", "down"], cwd=ROOT)
        gateway.terminate()
        gateway.wait(timeout=10)


def test_1_all_agents_connect(fleet):
    wait_until(lambda: all(a["state"] == "running" for a in agents().values()), 240, "3 agents running")


def test_2_idle_agents_suspend_themselves(fleet):
    wait_until(lambda: all(a["state"] == "suspended" and a["machine"] == "suspended"
                           for a in agents().values()), 300, "3 agents suspended")
    kinds = {e["detail"] for e in events() if e["kind"] == "state"}
    assert any("going_idle" in d for d in kinds) and any("(idle)" in d for d in kinds)


def test_3_foreign_user_is_refused_without_wake(fleet):
    since = time.time()
    status, _ = call("POST", "/api/channel/messages", {"bot_id": "bot-a", "user_id": "bob", "text": "intrus"})
    assert status == 403
    time.sleep(3)
    assert agents()["agent-a"]["state"] == "suspended" and not wake_events("agent-a", since)


def test_4_message_wakes_only_its_agent_and_is_delivered_once(fleet):
    since = time.time()
    status, _ = call("POST", "/api/channel/messages", {"bot_id": "bot-a", "user_id": "alice", "text": "bonjour"})
    assert status == 202
    reply = wait_until(lambda: [m for m in agent_messages("bot-a", "alice") if "reçu : bonjour" in m],
                       180, "agent-a reply")
    print(f"\nwake → reply latency: {time.time() - since:.1f}s")
    assert reply == ["[agent-a] reçu : bonjour"]
    assert not wake_events("agent-b", since) and not wake_events("agent-c", since)
    assert agents()["agent-b"]["state"] == "suspended" and agents()["agent-c"]["state"] == "suspended"


def test_5_cron_wakes_only_its_agent_and_delivers(fleet):
    subprocess.run([sys.executable, "scripts/cron_demo.py", "agent-c", "--schedule", "every 3m"],
                   cwd=ROOT, check=True)
    wait_until(lambda: agents()["agent-c"]["armed"], 60, "cron armed on agent-c")
    wait_until(lambda: agents()["agent-c"]["state"] == "suspended", 300, "agent-c asleep before fire")
    since = time.time()
    before = len(agent_messages("bot-c", "carol"))
    wait_until(lambda: len(agent_messages("bot-c", "carol")) > before, 400, "cron output for carol")
    fired = [e for e in events() if e["agent_id"] == "agent-c" and e["kind"] == "cron.fired"]
    assert fired, "cron fire accepted by agent-c"
    assert wake_events("agent-c", since)
    assert not wake_events("agent-b", since)
```
`python -m mhg.app` needs `if __name__ == "__main__": main()` at the bottom of `src/mhg/app.py` — add it.

- [ ] **Step 3: Run the e2e suite** (needs `dangerouslyDisableSandbox: true`, ~10 min): `uv run pytest -m e2e -s -v`. Fix what fails (in code or wiring, never by weakening an assertion about *which* agent woke). Expected: 5 passed, wake latency printed.

- [ ] **Step 4: README.md** — sections: what it proves; architecture sketch (copy from the spec); prerequisites (Docker, uv, image pull); run (`uv sync`, `uv run mhg`, `uv run python scripts/fleet.py up`, open `http://localhost:8080/channel` and `/admin`, `scripts/cron_demo.py agent-c`); tests (`uv run pytest`, `uv run pytest -m e2e -s`); `--mode stop`; Hermes wiring notes (from Task 8); POC limits (in-memory state, no real platforms, stub user identity is asserted by the UI).

- [ ] **Step 5: Full verification and commit**
Run: `uv run pytest -q && uv run ruff check . && uv run pytest -m e2e -s` — all green.
```bash
git add scripts tests README.md src/mhg/app.py
git commit -m "test: add end-to-end lifecycle scenarios and cron demo"
```
