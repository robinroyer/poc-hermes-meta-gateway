# Meta Hermes Gateway — POC design

Date: 2026-11-24 · Status: approved for implementation (POC)

## Goal

Prove that one process placed in front of several **real Hermes agents** can own
their whole lifecycle:

1. **Channels** — it fronts the messaging channels (a stub channel for now), routes
   each inbound message to the right agent and only that one, and refuses a user
   who is not the agent's owner.
2. **Wake on message** — if the target agent is asleep, the message is buffered,
   the agent's machine is resumed, and the message is delivered once it reconnects.
3. **Going idle** — when Hermes decides it is idle it drains through the relay
   `going_idle` handshake and asks us to suspend it; we pause its machine.
4. **Cron** — Hermes registers its cron jobs with us through the Chronos contract;
   at fire time we wake the right agent and fire the job.

Docker is the only machine backend in the POC, behind a `MachineDriver`
interface so another infrastructure can be added later.

Out of scope: real platforms (Telegram, mail), persistence across a meta
gateway restart, multi-instance connector, shared-bot/author binding,
production security hardening.

## References (Hermes main @ 2506f5b, image `nousresearch/hermes-agent:v0.23.4`)

- Relay contract: `website/docs/developer-guide/relay-connector-contract.md`
- Chronos contract: `website/docs/developer-guide/chronos-managed-cron-contract.md`
- Wire facts verified in source: `gateway/relay/ws_transport.py`, `gateway/relay/auth.py`,
  `gateway/relay/descriptor.py`, `gateway/scale_to_zero.py`, `gateway/run_shutdown.py`,
  `plugins/cron_providers/chronos/`.

## Architecture

One Python 3.12 process (`aiohttp`) on the host, plus Docker containers:

```
 browser ── /channel ─┐        ┌─ /admin
                      ▼        ▼
   ┌──────────────── meta gateway (host) ───────────────────────────┐
   │ channel    bot→agent routing, owner check, chat transcripts    │
   │ relay      WS /relay connector: hello→descriptor, inbound,     │
   │            outbound results, going_idle/ack, per-agent buffer, │
   │            ack-gated drain on reconnect                        │
   │ chronos    fake NAS: provision/cancel/list, one timer per job, │
   │            RS256 JWT + JWKS, POST fire with retry              │
   │ lifecycle  per-agent state machine, https /sleep and /wake     │
   │ machines   MachineDriver ← DockerDriver (pause|stop mode)      │
   └───────────────┬────────────────────────────────────────────────┘
        docker network "mhg"   (containers reach host via host.docker.internal)
   ┌──────────┬──────────┬──────────┬──────────┐
 hermes-a   hermes-b   hermes-c   fake-llm
 owner alice owner bob owner carol (OpenAI-compatible SSE, deterministic)
```

Listeners:
- `http://0.0.0.0:8080` — UI pages, JSON API, relay WS `/relay`, NAS
  `/api/agent-cron/*`, JWKS `/.well-known/jwks.json`.
- `https://0.0.0.0:8443` — `/sleep/{agent}` and `/wake/{agent}` only (Hermes
  requires an https sleep URL). Cert signed by a local CA generated at first run
  under `.mhg/`; the CA is appended to a CA bundle mounted in each container
  (`SSL_CERT_FILE`).

All state is in memory.

## Agents declaration — `agents.yaml`

```yaml
agents:
  - id: agent-a
    bot_id: bot-a
    owner: alice
    api_port: 18641        # host port published for the Hermes API server (8642)
  - id: agent-b  ...  owner: bob    api_port: 18642
  - id: agent-c  ...  owner: carol  api_port: 18643
```

Per-agent secrets (relay secret, fake Nous token, sleep/wake token) are derived
deterministically from a master secret in `.mhg/master.key` (generated once) with
HMAC, so the meta gateway and the container launcher agree without storing them.

## Hermes container configuration (per agent)

Env:
- `GATEWAY_RELAY_URL=http://host.docker.internal:8080`, `GATEWAY_RELAY_ID=<agent id>`,
  `GATEWAY_RELAY_SECRET=<derived>`; `GATEWAY_RELAY_PLATFORMS=telegram`,
  `GATEWAY_RELAY_BOT_IDS={"telegram":{"botId":"<bot id>"}}`.
- `HERMES_SCALE_TO_ZERO=1`,
  `GATEWAY_RELAY_SLEEP_URL=https://host.docker.internal:8443/sleep/<id>?token=<t>`,
  `GATEWAY_RELAY_WAKE_URL=https://host.docker.internal:8443/wake/<id>?token=<t>`.
- `API_SERVER_KEY=<derived ≥16 chars>`, `API_SERVER_HOST=0.0.0.0`.
- `SSL_CERT_FILE=/opt/mhg/ca-bundle.pem`.

`$HERMES_HOME=/opt/data` (one bind-mounted directory per agent) contains:
- `config.yaml`: model `provider: custom`, `base_url: http://fake-llm:8000/v1`,
  `default: <agent id>`, `context_length: 128000`; `nous.keepalive_interval_seconds: 0`;
  `gateway.scale_to_zero.idle_timeout_minutes` (demo: 0.5);
  `cron.provider: chronos`, `cron.chronos.portal_url: http://host.docker.internal:8080`,
  `callback_url: http://127.0.0.1:<api_port>` (the host view, used by the NAS to call back),
  `expected_audience: agent:<id>`, `nas_jwks_url: http://host.docker.internal:8080/.well-known/jwks.json`.
- `auth.json`: fake Nous login `{"version":1,"providers":{"nous":{"access_token":"<derived>","expires_at":"2099-01-01T00:00:00+00:00"}}}`.

Exact key names are validated against the image during the first implementation
task; deviations are fixed in the templates, not in this design.

Started by `scripts/fleet.py up|down` (Docker SDK). The container is started once;
afterwards the meta gateway drives it.

## Fake LLM

Tiny aiohttp OpenAI-compatible server (`/v1/chat/completions`, `/v1/models`),
streaming SSE `chat.completion.chunk`. Reply = `[<model>] reçu : <last user text>`.
Since `model` is the agent id, every reply is traceable to the agent that
produced it. Runs as a container on the `mhg` network.

## Components

| Module | Responsibility | Depends on |
|---|---|---|
| `config` | load `agents.yaml`, derive secrets | — |
| `registry` | `Agent` record + lifecycle state, events log | — |
| `machines` | `MachineDriver` protocol; `DockerDriver`; `FakeDriver` (tests) | docker SDK |
| `relay` | WS connector, sessions, buffer, outbound handling | registry, auth |
| `chronos` | NAS endpoints, timers, JWT signing, fire delivery | registry, lifecycle |
| `lifecycle` | wake/sleep orchestration, single-flight wake, https routes | machines, registry |
| `channel` | stub channel API, routing + owner check, transcripts | registry, relay, lifecycle |
| `tls` | local CA + server cert generation | cryptography |
| `web` | `/channel` and `/admin` static pages (polling JSON) | channel, registry |
| `app` | wiring, two listeners | all |

`MachineDriver` (async): `start(agent)`, `suspend(agent)`, `resume(agent)`,
`status(agent) -> MachineStatus` (`absent|running|suspended|stopped`).
`DockerDriver(mode="pause"|"stop")`: pause → `docker pause/unpause`;
stop → `docker stop/start`. Default `pause`.

## Lifecycle state machine (meta gateway view, per agent)

```
            wake (message buffered / cron due / manual)
 stopped ─────────────┐
 suspended ───────────┤
                      ▼
                  starting ──handshake ok──▶ running ──going_idle (ack sent)──▶ draining
                      │  timeout 120s            ▲                                │   │
                      ▼                          │ reconnect handshake            │   │ POST /sleep
                    error ◀── driver failure      └──────────────────────────────┘   ▼
                                                                                  suspended
```

- `running` = an authenticated WS session with a completed handshake. Inbound is
  delivered live.
- In any other state inbound is **buffered** (per-agent FIFO with `bufferId`).
- **Wake rule**: when an event is buffered (or a cron fire is due) for an agent in
  `stopped` or `suspended`, call `driver.resume` (or `start` if absent/stopped).
  Single-flight per agent: concurrent triggers share one wake.
- **Wake requested while draining** (message or cron due between `going_idle` and
  the sleep request): flag `wake_requested` on the agent; cleared when `running`.
- **Sleep request** (`POST /sleep/{id}` from Hermes' idle watcher, token checked):
  - refused with `409` if the agent is not `draining`, its buffer is non-empty or
    `wake_requested` is set
    (Hermes is fail-awake: it abandons the suspend, re-dials, we drain);
  - otherwise `driver.suspend` **then** respond `200` (the response reaches Hermes
    after unpause; pausing before answering means no re-dial can slip in between).
- **Reconnect handshake** in `draining`/`starting`: send buffered events in order,
  each as `{"type":"inbound","event":…,"bufferId":…}`; remove an entry only on its
  `inbound_ack`; when the buffer is empty, switch to live → `running`.
- **Unexpected socket close** while `running`: state → `starting` (Hermes
  re-dials by itself); inbound buffers meanwhile; no machine action.
- `suspended` is healthy-asleep in the admin view, never shown as down.

Known POC caveat: after a brokered suspend Hermes holds its re-dial for up to
60 s (`REDIAL_HOLD_MAX_S`). With `docker pause` a wake that comes less than 60 s
after the pause may wait for the remainder. The e2e suite measures wake
latency; `DockerDriver(mode="stop")` is the fallback if this proves a problem.

## Data flows

### Inbound message (stub channel)
1. `POST /api/channel/messages {bot_id, user_id, text}`.
2. Route `bot_id → agent`. Unknown bot → 404. `user_id != agent.owner` → 403,
   event `rejected` logged, **no wake, no buffer**.
3. Build `MessageEvent`: `text`, `message_type:"text"`, `message_id`,
   `source{platform:"telegram", chat_id:user_id, chat_type:"dm", user_id, user_name}`.
   Append it to the transcript of `(bot_id, user_id)`.
4. `running` → send live; else buffer (+ wake rule).

### Outbound (agent → channel)
WS `outbound` frame from an agent's session. The agent identity comes from the
authenticated session, never from the frame.
- `send` / `send_media` / `prompt` → append to the transcript `(agent.bot_id, chat_id)`,
  answer `{"success":true,"message_id":…}`.
- `edit` → replace the message in the transcript; `typing`/`react`/others →
  `{"success":true}`; `get_chat_info` → `{"name":chat_id,"type":"dm"}`.
Every frame gets an `outbound_result` immediately.

### Relay session
- Upgrade: `Authorization: Bearer base64url(gw_id:exp:hex(HMAC_SHA256(secret, "gw_id:exp")))`;
  unknown id / bad sig / expired → close `4401`.
- `hello {platform, botId}` → if `botId` ≠ the authenticated agent's `bot_id` → close
  `4403`; else reply `{"type":"descriptor","descriptor":{contract_version:1,
  platform:"telegram", label:"Stub", max_message_length:4096,
  supports_draft_streaming:false, supports_edit:false, supports_threads:false,
  markdown_dialect:"plain", len_unit:"chars", supported_ops:["send","typing","get_chat_info"]}}`.
- Every frame is one JSON object terminated by `\n`.
- `going_idle` → state `draining`, reply `going_idle_ack`.
- `interrupt` → logged.
- `POST /relay/policy` → 200.

### Cron (Chronos)
1. `hermes cron create …` (inside the agent's container, via `scripts/cron_demo.py <agent>`)
   → Hermes `POST /api/agent-cron/provision {job_id, fire_at, agent_callback_url, dedup_key}`
   with its fake Nous bearer. Bearer → agent (unknown → 401). Upsert by
   `(agent, job_id)`, (re)arm one timer → `200 {"schedule_id"}`.
2. `cancel {job_id}` → cancel timer, `200 {"ok":true}` (idempotent).
   `GET list` → `{"armed":[{job_id, fire_at, schedule_id}]}`.
3. At `fire_at`: if the agent is not `running`, apply the wake rule and wait until
   `running` (timeout 120 s). Mint JWT RS256 `{iss: portal_url, aud: "agent:<id>",
   purpose:"cron_fire", iat, exp: +120s}`, `POST {agent_callback_url}/api/cron/fire
   {job_id, fire_at}`. 202/200 → done (arm removed; Hermes re-provisions the next
   one). 503 / connection error → retry every 5 s, up to 24 times. 401/400 → log
   error and stop.
4. Hermes runs the job; its output comes back as a relay `send` to the owner's chat.

## Admin & channel UI

Plain HTML + vanilla JS, polling JSON every second.
- `/channel`: pick a user (alice/bob/carol) and a bot; see that chat's transcript;
  send a message. A refusal is shown inline.
- `/admin`: one row per agent: id, bot, owner, lifecycle state, machine status
  (from the driver), connected, buffered count, armed crons (job + fire_at), last
  activity; plus the last 100 events (wake reason, sleep, rejection, cron
  provision/fire, buffer drain). Button: wake. (No force-suspend: suspending
  without the `going_idle` drain would freeze a live relay session.)
- JSON: `GET /api/admin/state`, `GET /api/channel/transcript?bot_id&user_id`,
  `POST /api/channel/messages`, `POST /api/admin/agents/{id}/wake|suspend`.

## Error handling (POC level)

- Driver errors → state `error` + event; buffer kept; the next trigger retries the wake.
- Wake timeout (no handshake in 120 s) → `error`.
- Malformed frames → logged and ignored; the socket stays up.
- No retry/backoff beyond the cron fire retry described above.

## Testing

- **Unit** (`pytest`, no Docker, `FakeDriver`, aiohttp test server + a scripted
  fake-Hermes WS client): token verification, handshake & bot check, live
  delivery, outbound results/transcripts, owner refusal (no wake), buffer + wake
  single-flight, ack-gated drain with exactly-once delivery, going_idle → draining,
  sleep refused when buffer non-empty, sleep accepted → driver.suspend before 200,
  Chronos provision/cancel/list, timer fire with a JWT verifiable against `/jwks`,
  fire retry on 503, cron fire wakes only the owning agent.
- **E2E** (`pytest -m e2e`, real Docker, 3 real Hermes + fake LLM):
  1. alice → bot-a: agent-a woken, reply `[agent-a] …` in alice's chat; agent-b/c untouched.
  2. bob → bot-a: refused; agent-a state unchanged.
  3. idle: agent-a goes `draining` then `suspended` on its own; container paused.
  4. message to a suspended agent: buffered, woken, delivered exactly once; wake latency printed.
  5. cron on agent-c: provision seen; agent-c suspended; at fire time only agent-c
     is woken and carol receives the job output.

## Project layout

```
pyproject.toml  agents.yaml  README.md
src/mhg/{__init__,config,registry,tls,relay,chronos,lifecycle,channel,app}.py
src/mhg/machines/{__init__,base,docker,fake}.py
src/mhg/web/{channel.html,admin.html}
fake_llm/server.py  fake_llm/Dockerfile
deploy/templates/{config.yaml.tmpl, auth.json.tmpl}   (string.Template)
scripts/{fleet.py,cron_demo.py}
tests/unit/…  tests/e2e/…
```

## Implementation deviations (2026-11-24)

What was built differs from this spec on these points (details and measurements in the
README, "Hermes wiring notes"):

- Gateway ports are 18080 (http) and 18443 (https), read from `agents.yaml`: 8080 is taken
  on the target host.
- Hermes runs on the host network (the host firewall drops bridge-to-host traffic). There is
  no `mhg` Docker network; the fake LLM is published on `127.0.0.1:18000`; each agent's API
  server binds `127.0.0.1` on its own `API_SERVER_PORT` from `agents.yaml`.
- `/sleep` waits 2 s before re-checking for pending work and pausing, so Hermes' relay
  re-dial hold expires while the container is frozen.
- The gateway binds `127.0.0.1` by default (`--host` overrides it).
- There is no force-suspend: the admin API only has `POST /api/admin/agents/{id}/wake`, and
  the route list above mentioning `|suspend` is superseded.
