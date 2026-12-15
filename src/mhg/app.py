"""Wires the meta gateway together and serves it on two listeners (http + https)."""

from __future__ import annotations

import argparse
import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path

import aiohttp
from aiohttp import web

from mhg.admin import add_admin_routes
from mhg.auth import Auth, user_passwords
from mhg.channel import ChannelService
from mhg.channel_crons import ChannelCrons
from mhg.chronos import ChronosNas, HttpPost, JwtSigner
from mhg.config import API, NOUS, RELAY, WAKE, Settings, load_settings
from mhg.hermes_jobs import HermesJobsClient
from mhg.lifecycle import Lifecycle
from mhg.machines.base import MachineDriver
from mhg.machines.docker import DockerDriver
from mhg.machines.gvisor import GvisorDriver
from mhg.machines.kata import KataDriver
from mhg.registry import Registry
from mhg.relay import RelayHub
from mhg.tls import ensure_tls, server_ssl_context
from mhg.transcripts import Transcripts

logger = logging.getLogger(__name__)

WEB_DIR = Path(__file__).parent / "web"

# Hermes holds its relay re-dial for up to 60s after asking to sleep, but only starts that
# timer after a 1s dormant back-off. Freezing it before then runs the whole 60s after every
# resume; waiting a little longer lets the hold expire while the container is paused.
HERMES_REDIAL_SETTLE_S = 2.0

# The agents reach the gateway through the hostlink, which connects over loopback.
DEFAULT_HOST = "127.0.0.1"

DRIVERS = {"docker": DockerDriver, "kata": KataDriver, "gvisor": GvisorDriver}


@dataclass
class Services:
    registry: Registry
    lifecycle: Lifecycle
    relay: RelayHub
    chronos: ChronosNas
    channel: ChannelService
    channel_crons: ChannelCrons
    transcripts: Transcripts
    driver: MachineDriver
    jobs: HermesJobsClient | None = None


def build_services(
    settings: Settings,
    driver: MachineDriver,
    http_post: HttpPost,
    session_getter: Callable[[], aiohttp.ClientSession] | None = None,
) -> Services:
    registry = Registry(settings.agents)
    lifecycle = Lifecycle(registry, driver, suspend_settle_s=HERMES_REDIAL_SETTLE_S,
                          min_uptime_s=settings.min_uptime_minutes * 60)
    transcripts = Transcripts()
    relay_secrets = {a.id: settings.secret(a.id, RELAY) for a in settings.agents}
    relay = RelayHub(registry, lifecycle, transcripts, secret_for=relay_secrets.get)
    agent_by_token = {settings.secret(a.id, NOUS): a.id for a in settings.agents}
    jobs = HermesJobsClient(session_getter, lambda agent_id: settings.secret(agent_id, API)) \
        if session_getter else None
    chronos = ChronosNas(
        registry, lifecycle, JwtSigner.load_or_create(settings.state_dir / "jwt.pem"),
        portal_url=settings.portal_url,
        agent_for_token=lambda token: registry.find(agent_by_token.get(token, "")),
        http_post=http_post, jobs=jobs, store_path=settings.chronos_store,
    )
    channel = ChannelService(registry, relay, transcripts)
    channel_crons = ChannelCrons(registry, lifecycle, chronos, jobs)
    return Services(registry, lifecycle, relay, chronos, channel, channel_crons, transcripts, driver, jobs)


def build_agent_app(services: Services) -> web.Application:
    """What the agents call: the relay, the Chronos NAS and its JWKS."""
    app = web.Application()
    services.relay.add_routes(app)
    services.chronos.add_routes(app)
    return app


def build_ui_app(services: Services, auth: Auth) -> web.Application:
    """What humans use, behind a sign-in: the channel, its crons and the admin."""
    app = web.Application()
    auth.add_routes(app)
    services.channel.add_routes(app)
    services.channel_crons.add_routes(app)
    add_admin_routes(app, services.registry, services.lifecycle, services.relay,
                     services.driver, services.chronos.all_jobs)
    app.router.add_static("/static", WEB_DIR)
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


async def serve(settings: Settings, driver: MachineDriver, host: str = DEFAULT_HOST) -> None:
    tls = ensure_tls(settings.state_dir)
    async with aiohttp.ClientSession() as session:
        services = build_services(settings, driver, _json_poster(session), lambda: session)
        await services.lifecycle.sync_from_machines()
        services.chronos.restore()  # a past-due fire waits for its agent, which needs the listeners
        runners = []
        for app, port, ssl_context in (
            (build_agent_app(services), settings.http_port, None),
            (build_https_app(settings, services), settings.https_port, server_ssl_context(tls)),
            (build_ui_app(services, Auth.from_settings(settings)), settings.ui_port, None),
        ):
            runner = web.AppRunner(app)
            await runner.setup()
            await web.TCPSite(runner, host, port, ssl_context=ssl_context).start()
            runners.append(runner)
        logger.info("meta gateway up: http://localhost:%s/admin", settings.ui_port)
        try:
            await asyncio.Event().wait()
        finally:
            for runner in runners:
                await runner.cleanup()


def print_logins(settings: Settings) -> None:
    lines = [f"UI sign-in on http://localhost:{settings.ui_port}/login:",
             *(f"  {user} / {password}" for user, password in user_passwords(settings).items())]
    print("\n".join(lines), flush=True)  # before the gateway's logs, even when redirected to a file


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="mhg", description="Meta Hermes Gateway POC")
    parser.add_argument("--agents", type=Path, default=Path("agents.yaml"))
    parser.add_argument("--state-dir", type=Path, default=Path(".mhg"))
    parser.add_argument("--provider", choices=sorted(DRIVERS), default="docker",
                        help="docker: plain containers; kata: each container in a Kata VM; "
                             "gvisor: each container in a gVisor sandbox")
    parser.add_argument("--mode", choices=["pause", "stop"], default="pause")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--min-uptime-minutes", type=float,
                        help="never suspend a machine sooner after it was powered on "
                             "(default: gateway.min_uptime_minutes in agents.yaml, else 10)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = load_settings(args.agents, args.state_dir)
    if args.min_uptime_minutes is not None:
        settings = replace(settings, min_uptime_minutes=args.min_uptime_minutes)
    print_logins(settings)
    asyncio.run(serve(settings, DRIVERS[args.provider](mode=args.mode), host=args.host))


if __name__ == "__main__":
    main()
