# Meta Hermes Gateway (POC)

## Hermes wiring notes

Verified against `nousresearch/hermes-agent:v0.23.4` (its `gateway/` and `plugins/` match
Hermes `main@2506f5b`) during the real-container smoke test. Each item below is a deviation
from the original plan, or a fact the plan could not know.

### Networking: Hermes runs on the host network
- **Why:** the host firewall (UFW) drops traffic from Docker bridges to host ports that are
  not published by Docker. Hermes containers on a bridge network (`mhg` or the default one)
  timed out on `host.docker.internal:18080` (`relay error: timed out during opening handshake`).
  Loopback is always allowed.
- **How:** `scripts/fleet.py` starts Hermes with `network_mode=host` and pins
  `host.docker.internal` to `127.0.0.1` (`extra_hosts`). URLs and the TLS certificate
  (which covers `host.docker.internal`) are unchanged.
- Consequences:
  - Each agent's API server binds `API_SERVER_HOST=127.0.0.1` on `API_SERVER_PORT=<api_port>`
    from `agents.yaml` (instead of `0.0.0.0:8642` + a port mapping). `cron.chronos.callback_url`
    is `http://127.0.0.1:<api_port>` and works both from the gateway and inside the container.
  - The fake LLM is not on a shared network: it is published on `127.0.0.1:18000` and
    `model.base_url` is `http://127.0.0.1:18000/v1`. No `mhg` Docker network is created.
  - Hermes' other listeners use ephemeral ports; the dashboard is off unless `HERMES_DASHBOARD`
    is set, so agents do not collide on the host.
- Gateway ports come from `agents.yaml` (`gateway.http_port: 18080`, `https_port: 18443`);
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

### Noise you can ignore
- `⚠ install out of sync (pnpm: not installed or outdated)` on every `hermes` invocation.
- `[Api_Server] API server is network-accessible` only appears when binding `0.0.0.0`
  (not the case any more).
