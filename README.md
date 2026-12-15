# Meta Hermes Gateway (POC)

[![Demo: a sleeping Hermes agent is woken by a message, then a cron created in its web UI shows up in the gateway admin](docs/demo/demo-preview.png)](docs/demo/demo.mp4)

▶ **[Watch the demo (49 s)](docs/demo/demo.mp4)**: an agent asleep in the admin is woken by a
message on the channel and answers; a cron created in its Hermes web UI then shows up in the
gateway's admin, with its name and schedule, without waking anyone.

**The question this POC answers:** can one gateway sit in front of many
[Hermes](https://github.com/NousResearch/hermes-agent) agents, own their messaging channels
and their cron schedules, and let every agent's machine **sleep when it is idle** — while
still waking the **right agent, and only that one**, the moment a message arrives or a cron
job is due?

Running one always-on machine per agent is wasteful: most agents are idle most of the time.
Scaling them to zero only works if something that never sleeps holds what the agents would
otherwise hold themselves — the channel connections and the cron timers. This POC builds that
"meta gateway" in Python and tests it against **real Hermes containers**
(`nousresearch/hermes-agent:v0.23.4`), using the contracts Hermes already ships:

- the **relay connector contract**: Hermes dials out to the gateway over a WebSocket; the
  gateway delivers inbound messages, buffers them while the agent sleeps and replays them,
  exactly once, when it reconnects; Hermes announces it is going idle with `going_idle`;
- the **Chronos managed-cron contract**: Hermes registers each cron job's next run with the
  gateway, which keeps the timer and calls Hermes back (signed JWT) when the job is due;
- Hermes' **scale-to-zero watcher**: Hermes itself decides it is idle and asks the gateway to
  suspend its machine.

Machines are Docker containers here (`docker pause`/`unpause`), behind a small
`MachineDriver` interface so another infrastructure (VMs, Fly, Proxmox…) can be plugged in.
A second provider runs each agent in its own lightweight VM with
[Kata Containers](https://katacontainers.io/) (see [Kata Containers provider](#kata-containers-provider)), and a third one in a
[gVisor](https://gvisor.dev/) sandbox (see [gVisor provider](#gvisor-provider)).

## What is tested

With three real Hermes agents (`agent-a`/alice, `agent-b`/bob, `agent-c`/carol), each behind
its own bot on a stub messaging channel:

1. **Idle → suspend.** When an agent has nothing to do, Hermes drains through the relay
   (`going_idle`) and asks to sleep; the gateway pauses its container. A machine is never
   suspended less than 10 minutes after it was powered on (configurable).
2. **Wake on message.** A message to a sleeping agent is buffered, the gateway resumes that
   agent's container, and the message is delivered exactly once after the relay reconnects.
   The other agents stay asleep.
3. **Wake for cron.** Hermes registers its cron jobs with the gateway. When a job is due, the
   gateway wakes the owning agent only, fires the job, and the result lands in the owner's
   chat — even though the agent was asleep when the time came.
4. **Ownership.** Only a bot's owner may talk to it or manage its crons; a refused attempt is
   logged and wakes nothing.
5. **Visibility without waking.** The gateway keeps a persisted catalogue of every agent's
   crons (name, schedule, next run), so the channel and the admin show them without waking
   anyone. Crons can be added or deleted from the channel, or created in Hermes' own web UI.

All of this is covered by unit tests and by an end-to-end suite that drives the three real
containers (`uv run pytest -m e2e -s`). A local LLM (Qwen2.5 0.5B on llama.cpp, CPU only)
gives the agents real — if short — answers; the end-to-end suite uses a deterministic fake LLM
instead so it can assert exactly which agent replied.

What it does **not** cover: real messaging platforms (the channel is a stub), persistence of
anything but the cron catalogue, multi-instance gateways, and production-grade security (see
[POC limits](#poc-limits)).

## Architecture

```
 browser ── /channel ─┐        ┌─ /admin
                      ▼        ▼
   ┌──────────────── meta gateway (host) ───────────────────────────┐
   │ channel    bot→agent routing, owner check, chat transcripts    │
   │ relay      WS /relay connector: hello→descriptor, inbound,     │
   │            outbound results, going_idle/ack, per-agent buffer, │
   │            ack-gated drain on reconnect                        │
   │ chronos    fake NAS: provision/cancel/list, one timer per job, │
   │            RS256 JWT + JWKS, POST fire with retry, catalogue   │
   │            persisted in .mhg/chronos.json                      │
   │ crons      owner-only list/add/delete for the channel, through │
   │            Hermes' jobs API (/api/jobs)                        │
   │ lifecycle  per-agent state machine, https /sleep and /wake     │
   │ machines   MachineDriver ← DockerDriver (pause|stop mode)      │
   │                          ← KataDriver (same, in Kata VMs)      │
   │                          ← GvisorDriver (same, under gVisor)   │
   └───────────────┬────────────────────────────────────────────────┘
        host loopback ── hostlink (agent ports 18080/18443 + LLM 18000 only)
   ┌──────────┬──────────┬──────────┐   mhg-llm (llama.cpp, Qwen2.5 0.5B) — or mhg-fake-llm with
 hermes-a   hermes-b   hermes-c         --llm fake (OpenAI-compatible API on 127.0.0.1:18000)
 owner alice owner bob owner carol
 mhg-net-a  mhg-net-b  mhg-net-c      one bridge network per agent: no agent reaches another
```

Listeners (ports from the `gateway:` section of `agents.yaml`, bound to loopback; use
`--host` to change it):
- `http://127.0.0.1:18080`, **for the agents**: relay WebSocket `/relay`, Chronos NAS
  `/api/agent-cron/*`, JWKS. No human route is served there.
- `http://localhost:18090`, **for humans**: sign-in (`/login`), UI pages (`/channel`,
  `/admin`) and their JSON API. Every route needs a session (see [Sign-in](#sign-in)); the
  hostlink never carries this port to the agents.
- `https://127.0.0.1:18443`: `/sleep/{agent}` and `/wake/{agent}` only (Hermes requires an
  https sleep URL). The certificate is signed by a local CA generated under `.mhg/` on first
  run and mounted into each container as its CA bundle.

### LLM

`fleet.py up` runs a **real, tiny LLM** by default, chosen for speed over quality:
Qwen2.5-0.5B-Instruct (Q4_K_M GGUF, ~0.4 GB, downloaded once into `.mhg/models/`; answers are
short, often in English, sometimes off) served on CPU by the llama.cpp
server image (`ghcr.io/ggml-org/llama.cpp:server`, OpenAI-compatible, tool-call template via
`--jinja`). Two requests run in parallel, each with a 64k context (YaRN over the model's native
32k; Hermes refuses less than 64k). No GPU needed.

For better, French answers switch `MODEL_FILE`/`REAL_MODEL` in `scripts/fleet.py` to
Qwen2.5-1.5B-Instruct (~1 GB). Measured with it on this host (14 cores, no GPU): first reply in
a fresh session ~14 s, next replies ~2 s, short, in French and on topic; the 0.5B model is
about 3x faster.

Hermes is configured to fit such a model (`deploy/templates/config.yaml.tmpl`):
- `agent.system_prompt` asks for one or two short sentences;
- `platform_toolsets.telegram: []` — no tools on the relay surface. With Hermes' default tool
  belt the prompt is ~12k tokens (minutes per reply on CPU) and a 1–2B model invents tool calls;
- `auxiliary.background_review` and `auxiliary.title_generation` are disabled: these side calls
  carry large prompts and starved the reply on CPU.

Llama-3.2-1B-Instruct (~0.8 GB) was tried first: it drifted off-topic and into English under
Hermes' prompt. CroissantLLM (French-first) was ruled out: its 2k context cannot hold Hermes'
prompt.

`fleet.py up --llm fake` uses the deterministic fake LLM instead: it replies
`[<agent-id>] reçu : <user text>`, so every reply says which agent produced it. The e2e suite
uses it.

## Prerequisites

- Docker (the daemon must be reachable by your user).
- [uv](https://docs.astral.sh/uv/) and Python 3.12+.
- The Hermes image: `docker pull nousresearch/hermes-agent:v0.23.4`.
  `scripts/fleet.py up` pulls the llama.cpp server image and downloads the model on first run
  (~1 GB); with `--llm fake` it builds the fake LLM image (`mhg-fake-llm`) instead.
- Free ports: 18080, 18443, 18090 (gateway), 18000 (LLM), 18641-18643 (Hermes API servers),
  19641-19643 (Hermes web UIs).
- Only for the Kata provider: Kata Containers and KVM (see
  [Kata Containers provider](#kata-containers-provider)).
- Only for the gVisor provider: `runsc` registered in Docker (see [gVisor provider](#gvisor-provider)).

## Run

Start the gateway **before** the fleet: Hermes backs off for minutes between relay retries
if the gateway is not there.

```sh
uv sync
uv run mhg                                    # terminal 1: the meta gateway
uv run python scripts/fleet.py up             # terminal 2: LLM + 3 Hermes containers
```

- The gateway prints one sign-in per user at startup (`alice`, `bob`, `carol` and `admin`).
- Open `http://localhost:18090/login` and sign in as alice, bob or carol to chat on
  `/channel`. The bot list only offers the signed-in user's own bots, and the top bar shows
  that bot's agent and whether it is awake, waking up or asleep. The owner can also list, add
  and delete the agent's crons there. The owner-only check guards the API too (another user's
  bot gives a 403, logged as `channel.rejected`). Sign in as `admin` for
  `http://localhost:18090/admin` to watch states, buffers, all crons and categorised events
  (`channel.*`, `idle.*`, `relay.*`, `cron.*`, `state`, `wake`, `error`).
- **Minimum uptime.** Once the gateway powers a machine on (start or resume), it refuses to
  suspend it for `gateway.min_uptime_minutes` (10 by default, in `agents.yaml`; override with
  `uv run mhg --min-uptime-minutes N`). Hermes still decides when it is idle: a refused sleep is
  logged as `idle.sleep refused (minimum uptime: … left)`, Hermes stays up and asks again about a
  minute later. A re-dial after a refusal does not restart the clock.
- With the default `--idle-minutes 0.5`, an idle agent is suspended about a minute after its
  last activity, once its minimum uptime has elapsed.
- Create a demo cron on one agent (wakes it, then runs `hermes cron create` inside it):
  ```sh
  uv run python scripts/cron_demo.py agent-c            # default --schedule "every 3m"
  ```
  At each fire, carol receives `Cronjob Response: bonjour-carol ...` followed by the agent's
  answer to the prompt in her chat with `bot-c`, even if agent-c was asleep (with `--llm fake`,
  the answer is `[agent-c] reçu : Dis bonjour à carol`).
- Tear down: stop the gateway first, then `uv run python scripts/fleet.py down` (removes the
  `mhg-*` containers, the agents' homes and `.mhg/chronos.json`, which lists the jobs of
  those homes: a gateway still running would rewrite it).

## Sign-in

The channel and the admin are served on their own port (`gateway.ui_port`, 18090), apart from
the port the agents use, and every route there needs a session:

- Users are the bot owners of `agents.yaml` plus `admin`. Each password is derived from
  `.mhg/master.key` (purpose `login`), so it is stable across restarts; `uv run mhg` prints them.
- `POST /api/login` with JSON `{user, password}` sets the session cookie (12 h, signed with a
  secret derived from the master key). `POST /api/logout` clears it, `GET /api/me` names the user.
- Without a session, an API call gets 401 and a page redirects to `/login`. Only `admin`
  reaches `/admin` and `/api/admin/*` (403 otherwise); `/` sends each user to their page.
- Sessions live in the gateway's memory: signing out revokes the token, and a gateway
  restart signs everyone out.
- The UI only answers under the host name `localhost` (a page on `127.0.0.1:18090` redirects
  there, an API call gets 421). Browsers scope cookies by host name but not by port, and the
  admin opens the agents' web UIs on `127.0.0.1`, so an agent never receives a session cookie.
- The channel acts for the signed-in user: no request carries a `user_id` any more, and a
  user only sees and talks to their own bots, reads their own conversations and manages their
  own crons.

## Cron management

Hermes owns its jobs (its home, `hermes cron` CLI, `/api/jobs` API). The gateway keeps a
catalogue of the jobs Hermes provisioned through Chronos and adds their metadata to it.

- **Catalogue.** Each provisioned job (`job_id`, next `fire_at`, callback) is persisted in
  `.mhg/chronos.json` with its metadata (`name`, `schedule`, `prompt`, `deliver`) and the
  result of its last fire (`last_fire_at`, `last_status`: `accepted 202`, `refused <code>`,
  `gave up` or `failed`). It is rewritten on every change. At startup the gateway re-arms
  it, and a fire that is already past due runs immediately.
- **Metadata enrichment.** Chronos provisions carry no name or prompt. When a job is
  provisioned without known metadata (for example one created with `hermes cron create`), the
  gateway reads it once from the agent's `GET /api/jobs/{id}`; the agent is awake at that
  moment since it is the one provisioning. The metadata is kept when Hermes provisions the
  next occurrence after a fire. A Hermes `cancel` or a delete drops the job and its metadata.
- **Channel endpoints.** All three act for the signed-in user and are owner-only: an
  unknown bot gives 404, another user's bot gives 403 plus a `channel.rejected` event, and
  nothing is woken.
  - `GET /api/channel/crons?bot_id=` → `{"crons": [{job_id, name, schedule, prompt,
    deliver, fire_at, last_fire_at, last_status}]}`. It is served from the catalogue and
    **never wakes the agent**. Metadata fields are `null` while unknown.
  - `POST /api/channel/crons` with JSON `{bot_id, name, schedule, prompt}` wakes the
    agent, waits for it to run, then creates the job through Hermes' `POST /api/jobs` with
    `deliver: telegram:<user>`. Answers 201 `{"cron": ...}`. Hermes refusing the job (bad
    schedule, ...) gives 400 with Hermes' message, Hermes failing gives 502, and an agent
    that does not wake in time gives 504.
  - `DELETE /api/channel/crons/{job_id}?bot_id=` (`Content-Type: application/json`,
    no body) only accepts a job of that agent's catalogue (404 otherwise). It wakes the
    agent, deletes the job in Hermes and forgets it. Answers 200 `{"deleted": job_id}`.
- **Channel UI.** The "Crons de l'agent" table under the chat lists the selected bot's crons
  (polled every 3 s, without waking). The owner can delete a job there or add one (name,
  planning such as `every 3m`, prompt). The page shows "réveil de l'agent…" while the agent
  is being woken.
- **Admin.** `GET /api/admin/state` has a top-level `crons` list: every agent's jobs, with
  `agent_id`, `owner` and `bot_id`. `/admin` shows it as one global table.

### Hermes web UI from the admin

Each agent may declare a `dashboard_port` in `agents.yaml` (19641–19643 here). `fleet.py up`
then starts Hermes' own web UI (its dashboard) in the container, published on
`127.0.0.1:<dashboard_port>` (`HERMES_DASHBOARD=1`, `HERMES_DASHBOARD_HOST=0.0.0.0`,
`HERMES_DASHBOARD_PORT`), behind a sign-in (see [Web UI sign-in](#web-ui-sign-in)).

`/admin` shows an **interface** button per agent. It calls `POST /api/admin/agents/{id}/ui`,
which logs `admin.ui_open`, wakes the agent if it sleeps, waits until it is `running` (504
otherwise) and returns the URL; the page then opens it in a new tab. While a dashboard tab is
open, Hermes counts it as activity and does not go idle — close the tab to let the agent sleep.

### Events

`/admin` shows the latest 100 events and filters them by category.

| kind | meaning |
|---|---|
| `channel.message` | a user message to a bot, delivered `live` or `buffered` for a sleeping agent |
| `channel.rejected` | a non-owner was refused (`message`, `cron.list`, `cron.add` or `cron.delete`) |
| `channel.reply` | an agent message sent to a user (replies and cron outputs) |
| `channel.cron.add` / `channel.cron.delete` | the owner added or deleted a cron from the channel |
| `idle.going_idle` | Hermes announced it is idle on the relay and the gateway acked it |
| `idle.sleep` | Hermes' `POST /sleep`: `accepted (machine suspended)` or `refused (<reason>)` |
| `idle.wake_url` | Hermes called its wake URL |
| `relay.connected` / `relay.closed` | relay handshake done / relay socket closed |
| `relay.drained` | Hermes acked a buffered inbound message after reconnecting |
| `cron.provision` / `cron.cancel` | Hermes armed (or re-armed) / cancelled a job through Chronos |
| `cron.fire` / `cron.fired` / `cron.retry` | a job is due / its fire was accepted / a fire attempt is retried |
| `cron.meta` / `cron.forget` / `cron.restore` | metadata fetched from Hermes / job forgotten after a delete / job re-armed at startup |
| `state` | lifecycle transition, with its reason |
| `wake` | the gateway is waking an agent; the detail is the cause (`cron <job_id>`, `cron add`, ...) |
| `interrupt` | Hermes sent a relay `interrupt` frame for a session (logged only) |
| `admin.ui_open` | the admin opened an agent's Hermes web UI (waking it first if needed) |
| `error` | something failed (wake, fire, Hermes jobs API, metadata fetch) |

### `--mode stop`

`uv run mhg --mode stop` suspends agents with `docker stop` instead of `docker pause`, and
wakes them with `docker start`. Hermes then reboots on every wake (about 10 s; its home and
cron jobs survive on the bind mount) instead of resuming in well under a second, but it is
not subject to the re-dial hold described in the wiring notes.

## Kata Containers provider

`--provider kata` runs each Hermes agent in a Kata VM: Docker still manages the container, but
the Kata runtime (`io.containerd.kata.v2`) boots it in its own QEMU VM with its own guest
kernel. The gateway logic is unchanged.

```sh
uv run mhg --provider kata                                   # terminal 1
uv run python scripts/fleet.py up --provider kata            # terminal 2
```

Use the same `--provider` on both commands. `KataDriver` (`src/mhg/machines/kata.py`) suspends
and resumes the same way as `DockerDriver`, but it refuses to drive a container that does not
run on the Kata runtime, so a plain container can never pass for a VM.
- `--mode pause` (default): `docker pause` freezes the agent's processes inside the VM. The VM
  keeps its RAM, and the guest clock keeps running, so Hermes' re-dial hold expires during the
  pause as it does with Docker.
- `--mode stop`: `docker stop` shuts the VM down, and `docker start` boots a new one.

### Host setup

Verified with Kata 4.4.0 (static release unpacked in `/opt/kata`), QEMU and the default
configuration (1 vCPU, 2 GB per VM, virtio-fs), on Ubuntu 24.04 with Docker 29. Docker has to
find the shim on its daemon's PATH:

```sh
sudo ln -s /opt/kata/bin/containerd-shim-kata-v2 /usr/local/bin/
docker run --rm --runtime io.containerd.kata.v2 busybox uname -r   # a guest kernel, not the host's
```

No `daemon.json` change or Docker restart is needed. The user needs access to `/dev/kvm`.

### Networking: one network per agent, and the hostlink

Whatever the provider (`docker`, `kata` or `gvisor`), `fleet.py`:
- puts each agent alone on its own bridge network, `mhg-net-<agent id>`, so no agent can reach
  another one. No agent runs on the host network, and agents run without `NET_RAW` (no
  hand-built packets);
- publishes each agent's API server and web UI on the host loopback (`127.0.0.1:<api_port>`,
  `127.0.0.1:<dashboard_port>`). Hermes binds them on `0.0.0.0` inside its own network. The
  gateway URLs (`callback_url`, admin "interface" button) are unchanged;
- starts the **hostlink** (`scripts/hostlink.py`, in `python:3.12-slim`), which carries the
  gateway's agent ports (18080, 18443) and the LLM port (18000) from the agents' networks to the
  host loopback, and nothing else. UFW drops bridge→host traffic, so the hostlink has two halves
  that meet on unix sockets in `.mhg/hostlink/`: `mhg-hostlink` listens on every agent's
  network, and `mhg-hostlink-host` runs on the host network and connects to `127.0.0.1`. It is a
  TCP relay to those fixed ports, not a router (`net.ipv4.ip_forward=0` in its namespace). `host.docker.internal` is pinned to the bridge
  half on each agent's network, so the agents' URLs and the TLS certificate do not change (TLS
  goes through it end to end).

Hermes' LLM URL is `http://host.docker.internal:18000/v1`. The real LLM runs with
`--no-slots`: llama.cpp's `/slots` endpoint would show any agent the prompts of the others.
The e2e suite checks the isolation from inside agent-a (scenario 1c): the gateway's agent
ports answer through the hostlink, while agent-b's API server and web UI, and the gateway
through the bridge's gateway address, do not.

### Web UI sign-in

Hermes requires a sign-in on any non-loopback bind, so each agent's web UI uses Hermes'
basic-auth provider. The username is the agent id, and the password is derived from the
master key (purpose `dashboard`). `fleet.py up` prints both. The admin's
"interface" button opens the Hermes login page; sign in there once per agent.

### Measured on this host (fake LLM)

- VM boot: about 3 s for a bare `busybox`. Hermes connects to the relay about 20 s after
  `fleet.py up`.
- Wake after a 65 s pause, message to reply: 0.73 s with one agent. In the e2e suite (three VMs):
  wake → relay handshake 0.11 s, message → reply 2.42 s.
- `MHG_PROVIDER=kata uv run pytest -m e2e -s -v`: all 6 scenarios pass in about 13 min.

## gVisor provider

`--provider gvisor` runs each Hermes agent in a [gVisor](https://gvisor.dev/) sandbox: Docker
still manages the container, but the `runsc` runtime puts it behind gVisor's user-space kernel
(the Sentry), which answers the agent's system calls instead of the host kernel. There is no VM
and no guest kernel to boot. The gateway logic is unchanged.

```sh
uv run mhg --provider gvisor                                 # terminal 1
uv run python scripts/fleet.py up --provider gvisor          # terminal 2
```

`GvisorDriver` (`src/mhg/machines/gvisor.py`) shares `SandboxedDriver` with `KataDriver`: same
pause/stop lifecycle, and it refuses a container that does not run on `runsc`. Networking (bridge
+ hostlink) and the web UI sign-in are the same as for Kata.

### Host setup

Verified with gVisor release-20261207.4 (`systrap` platform, no KVM needed) on Ubuntu 24.04 with
Docker 29 (systemd cgroup driver):

```sh
U=https://storage.googleapis.com/gvisor/releases/release/latest/$(uname -m)
curl -fLO $U/gvisor.tar.bz2 -fLO $U/gvisor.tar.bz2.sha512 && sha512sum -c gvisor.tar.bz2.sha512
mkdir gvisor && tar -xjf gvisor.tar.bz2 -C gvisor          # runsc, its shim and gvisor-bin/
sudo cp -r gvisor/runsc gvisor/containerd-shim-runsc-v1 gvisor/gvisor-bin /usr/local/bin/
sudo runsc install && sudo systemctl reload docker        # registers the `runsc` runtime
docker run --rm --runtime runsc busybox uname -r           # 4.19.0-gvisor, not the host's kernel
```

`systemctl reload` re-reads `daemon.json` without stopping running containers. Use the
`runsc` runtime that `runsc install` registers: on this host, the containerd shim
(`--runtime io.containerd.runsc.v1`) starts a sandbox that dies at once (exit 128) under
Docker's systemd cgroup driver.

### Measured on this host (fake LLM, one agent)

| | Docker (runc) | Kata | gVisor |
|---|---|---|---|
| RAM, awake | ~460 MB | ~1050 MB | ~515 MB |
| RAM, paused | ~460 MB | ~1050 MB | ~515 MB |
| `fleet.py up` → relay connected | 23 s | 61–73 s | 32 s |
| Wake after a 65 s pause: → relay handshake | 0.02 s | 0.11 s | 0.39 s |
| Wake after a 65 s pause: message → reply | 1.8 s | 2.4 s | 8.4 s |

RAM is the container's cgroup (`memory.current`) for Docker and gVisor (under gVisor, ~460 MB of
it is the Sentry's memory file), and the RSS of QEMU, virtiofsd and the shim for Kata (QEMU keeps
every page the guest touched: ~860 MB). `docker pause` frees no memory with any runtime; only
`--mode stop` does. Latencies come from the e2e suite (scenario 4). The gVisor reply is slower:
Hermes' work on a message goes through the Sentry's system calls.
`MHG_PROVIDER=gvisor uv run pytest -m e2e -s -v`: all 6 scenarios pass in about 14 min.

## Tests

```sh
uv run pytest                  # unit suite: no Docker, fake driver and scripted fake Hermes
uv run pytest -m docker        # Docker driver test: needs a local Docker daemon
uv run pytest -m kata          # Kata driver test: pause/stop a real Kata VM
uv run pytest -m gvisor        # gVisor driver test: pause/stop a real gVisor sandbox
uv run pytest -m e2e -s -v     # end-to-end against the 3 real containers (~12 min)
MHG_PROVIDER=kata uv run pytest -m e2e -s -v   # the same scenarios with the agents in Kata VMs
MHG_PROVIDER=gvisor uv run pytest -m e2e -s -v # the same scenarios in gVisor sandboxes
```

The e2e suite starts the gateway (`python -m mhg.app`, log in `.mhg/e2e-gateway.log`) and
the fleet itself, so stop any running gateway and fleet first. It always runs
`fleet.py down` and stops the gateway at the end, and deletes `.mhg/chronos.json` before
and after the run. Scenarios, in order:

1. all three agents connect;
   - 1b: the gateway's agents port serves no human route (404);
   - 1c: from inside agent-a, the gateway's agent ports answer through the hostlink, while
     the UI port, agent-b's API server and web UI, and the gateway through the bridge's
     gateway address do not;
2. all three go idle and are suspended on their own (containers paused), with
   `idle.going_idle` and an accepted `idle.sleep` each;
3. bob writing to bot-a is refused (`channel.rejected`), and agent-a stays asleep;
4. alice writing to bot-a wakes agent-a only; the reply `[agent-a] reçu : bonjour` arrives
   exactly once, and the wake latency is printed;
5. a cron on agent-c fires while agent-c is asleep: only agent-c is woken, and carol
   receives the job output exactly once;
6. cron management from the channel on bot-c: carol deletes test 5's job (created with the
   CLI, named through metadata enrichment). bob's list and add are refused while agent-c
   sleeps, and nothing wakes. carol adds a job (`every 3m`): 201, visible with its metadata
   in her list and in the admin `crons`. Her list does not wake the sleeping agent-c. At
   fire time only agent-c wakes, the output arrives once, and the next occurrence keeps the
   metadata with `last_status` accepted. carol deletes it: gone from both lists, and no fire
   until 30 s past its next fire time. agent-a and agent-b are never woken.

## POC limits

- **In-memory state.** Buffers, transcripts and events are lost when the gateway restarts.
  The cron catalogue (`.mhg/chronos.json`) survives it, as long as the agents' homes are
  kept (no `fleet.py down`).
- **No real platforms.** The stub channel pretends to be Telegram on the relay.
- **POC-grade sign-in.** Passwords are derived from `.mhg/master.key`, printed at startup and
  never rotated; there is no rate limit on `/api/login`. The session cookie is `HttpOnly` and
  `SameSite=Strict`, and the POST and DELETE endpoints require `Content-Type:
  application/json`, so a cross-site page cannot act in a session. Any other server a user
  opens on `localhost` (any port) would receive that cookie: do not browse agent-served pages
  on `localhost`.
- **Agents keep internet access** through their bridge (Docker's NAT); only the host and the
  other agents are out of reach.
- **The LLM is shared**: every agent's requests go to the same llama.cpp server.
- **Wake shortly after a pause is slow.** An agent woken less than about 60 s after it was
  paused waits for the rest of Hermes' re-dial hold (see below). `--mode stop` avoids it.
- The wake token appears in the gateway's access log (sleep URL query string).

## Hermes wiring notes

Verified against `nousresearch/hermes-agent:v0.23.4` (its `gateway/` and `plugins/` match
Hermes `main@2506f5b`) during the real-container smoke test. Each item below is a deviation
from the original plan, or a fact the plan could not know.

### Networking: agents reach the host through the hostlink
- **Why:** the host firewall (UFW) drops traffic from Docker bridges to host ports that are
  not published by Docker. Hermes containers on a bridge network timed out on
  `host.docker.internal:18080` (`relay error: timed out during opening handshake`). The POC
  first ran Hermes on the host network instead, which let every agent reach the others and
  every local service; it now uses one bridge per agent and the hostlink (see
  [Networking](#networking-one-network-per-agent-and-the-hostlink)).
- Each agent's API server binds `0.0.0.0:<api_port>` (`API_SERVER_PORT` from `agents.yaml`)
  inside its network and is published on `127.0.0.1:<api_port>`. `cron.chronos.callback_url`
  is `http://127.0.0.1:<api_port>`, which the gateway reaches through that published port.
- The LLM (real or fake) is published on `127.0.0.1:18000` and reached through the hostlink.
- Gateway ports come from `agents.yaml` (`gateway.http_port: 18080`, `https_port: 18443`,
  `ui_port: 18090`);
  8080 is taken on this host.

### Container user
- The image starts as root (s6-overlay) and drops to its `hermes` user. `--user` is refused.
- `HERMES_UID`/`HERMES_GID` are set to the invoking user's ids, so the bind-mounted home
  (`.mhg/agents/<id>` → `/opt/data`) stays owned by us and `fleet.py down` can delete it.
- Run CLI commands as that user: `docker exec -u hermes ...` (as root they leave root-owned
  files in the home).
- Hermes rewrites `config.yaml` at runtime (adds `_config_version`, `onboarding.seen.*`).

### Messaging
- Relay inbound is authorized upstream: the relay adapter declares
  `authorization_is_upstream`, so the connector (our owner-only channel) is the gate. The boot
  warning "No env user allowlists configured" is harmless here.
- `TELEGRAM_HOME_CHANNEL=<owner>` is set per agent. Without it, Hermes sends a one-time
  "No home channel is set for Telegram ... /sethome" message before the first reply. It is also
  the home target for cron delivery.
- Hermes adds paragraphs around the user text it sends to the LLM: `[System note: ...]`
  (for example on the first message ever), and for cron runs
  `[IMPORTANT: You are running as a scheduled cron job ...]` plus `[CURRENT RUN TIME: ...]`.
  The fake LLM drops these paragraphs, so it echoes only the user's text or the job prompt.
- Hermes wraps cron results: `Cronjob Response: <name>\n(job_id: ...)\n-------------\n\n<reply>
  \n\nTo stop or manage this job, ...`.

### Scale-to-zero and docker pause
- Arms as documented (`scale-to-zero: armed (idle timeout 30s)`). With
  `idle_timeout_minutes: 0.5`, `going_idle` comes about 50-60 s after the last activity.
- **Gateway fix (`HERMES_REDIAL_SETTLE_S = 2.0` in `src/mhg/app.py`):** Hermes' brokered
  suspend (sleep URL) assumes the platform *stops* the machine. Before POSTing the sleep URL
  it holds its relay re-dial for up to 60 s (`REDIAL_HOLD_MAX_S`). That timer only starts
  after a 1 s dormant back-off. If `docker pause` happens immediately, the whole hold runs
  *after* unpause, so every wake took 30-60 s (measured: 60.6 s after a 7 s pause, 30.4 s
  after a 90 s pause; the 30 s case is the next watcher tick abandoning the stale quiesce).
  `/sleep` now waits 2 s before re-checking for pending work and pausing. The hold timer is
  then already running and expires while the container is frozen (`CLOCK_MONOTONIC` keeps
  running under `docker pause`). Measured after a 75 s pause: wake→handshake 37 ms,
  message→reply 0.26 s. If the agent is woken less than about 60 s after it was paused, it
  still waits for the rest of the hold.

### Cron (Chronos)
- Working create command (provisions from the CLI process, the gateway sees
  `cron.provision` immediately):
  ```sh
  docker exec -u hermes mhg-agent-a hermes cron create "every 3m" "Dis bonjour" \
      --name smoke-bonjour --deliver telegram:alice
  ```
- `--deliver telegram:<owner>` routes over the relay (`GATEWAY_RELAY_PLATFORMS=telegram`):
  the result arrives as a relay `outbound` message to that chat.
- After each fire (202) Hermes immediately provisions the next occurrence (same `job_id`, new
  `fire_at`).
- `auth.json` with only `providers.nous.access_token` is enough for `is_available()`.
  Keep `nous.keepalive_interval_seconds: 0`.
- Jobs API (used by the channel's cron management): `POST /api/jobs`, `GET` and `DELETE
  /api/jobs/{id}` on the agent's API server, with `Authorization: Bearer <API_SERVER_KEY>`.
  Create and get answer `{"job": {id, name, prompt, deliver, schedule, schedule_display,
  ...}}`; `schedule` is a parsed object, so the gateway shows `schedule_display`. Job ids are
  12 hex characters. Errors are `{"error": "<text>"}`, except a bad key (401), which gives
  `{"error": {"message": ...}}`. A job created through the API is provisioned to Chronos
  right away, the same as with the CLI.

### Noise you can ignore
- `⚠ install out of sync (pnpm: not installed or outdated)` on every `hermes` invocation.
- `[Api_Server] API server is network-accessible`: each agent's API server binds `0.0.0.0`
  inside its own network (only published on the host loopback), and it requires its key.
