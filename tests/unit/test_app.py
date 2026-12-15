import asyncio
import socket
import ssl
from datetime import UTC, datetime, timedelta
from pathlib import Path

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from mhg.app import (
    build_agent_app,
    build_https_app,
    build_services,
    build_ui_app,
    main,
    print_logins,
    serve,
)
from mhg.auth import ADMIN, Auth, user_passwords
from mhg.config import API, NOUS, RELAY, WAKE, AgentConfig, Settings
from mhg.machines.base import MachineStatus
from mhg.machines.fake import FakeDriver
from mhg.registry import State
from mhg.tls import ensure_tls, server_ssl_context
from tests.unit.fake_hermes import FakeHermes


def settings(tmp_path: Path) -> Settings:
    agents = (AgentConfig("agent-a", "bot-a", "alice", 18641), AgentConfig("agent-b", "bot-b", "bob", 18642))
    return Settings(agents=agents, master_key=b"m" * 32, state_dir=tmp_path, min_uptime_minutes=0)


async def no_post(url, bearer, body):
    return 202


def pinned_auth(s: Settings) -> Auth:
    """The real sign-in, pinned to the test client's host instead of localhost."""
    return Auth(user_passwords(s), ui_host="127.0.0.1")


async def signed_in_ui(aiohttp_client, s: Settings, services, user: str):
    client = await aiohttp_client(build_ui_app(services, pinned_auth(s)))
    response = await client.post("/api/login", json={"user": user, "password": user_passwords(s)[user]})
    assert response.status == 200
    return client


@pytest.fixture(autouse=True)
def no_login_printout(monkeypatch):
    monkeypatch.setattr("mhg.app.print_logins", lambda settings: None)


async def test_message_wakes_target_then_idle_sleep(aiohttp_client, tmp_path):
    s = settings(tmp_path)
    driver = FakeDriver({"agent-a": MachineStatus.SUSPENDED, "agent-b": MachineStatus.SUSPENDED})
    services = build_services(s, driver, no_post)
    await services.lifecycle.sync_from_machines()
    http = await aiohttp_client(build_agent_app(services))
    ui = await signed_in_ui(aiohttp_client, s, services, "alice")
    tls = ensure_tls(tmp_path)
    https = TestServer(build_https_app(s, services))
    await https.start_server(ssl=server_ssl_context(tls))

    resp = await ui.post("/api/channel/messages", json={"bot_id": "bot-a", "text": "hey"})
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
    transcript = await (await ui.get("/api/channel/transcript?bot_id=bot-a")).json()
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


def test_gateway_binds_loopback_by_default(monkeypatch):
    bound = {}

    async def fake_serve(settings, driver, host):
        bound["host"] = host

    monkeypatch.setattr("mhg.app.serve", fake_serve)
    monkeypatch.setattr("mhg.app.load_settings", lambda *_: None)
    monkeypatch.setattr("mhg.app.DRIVERS", {"docker": lambda mode: None})
    main([])
    assert bound["host"] == "127.0.0.1"


def test_minimum_uptime_can_be_overridden_on_the_command_line(monkeypatch, tmp_path):
    served = {}

    async def fake_serve(settings, driver, host):
        served["settings"] = settings

    monkeypatch.setattr("mhg.app.serve", fake_serve)
    monkeypatch.setattr("mhg.app.load_settings", lambda *_: settings(tmp_path))
    monkeypatch.setattr("mhg.app.DRIVERS", {"docker": lambda mode: None})
    main(["--min-uptime-minutes", "2"])
    assert served["settings"].min_uptime_minutes == 2


@pytest.mark.parametrize("provider", ["kata", "gvisor"])
def test_a_sandboxed_provider_drives_its_machines_in_the_chosen_mode(monkeypatch, provider):
    served = {}

    async def fake_serve(settings, driver, host):
        served["driver"] = driver

    monkeypatch.setattr("mhg.app.serve", fake_serve)
    monkeypatch.setattr("mhg.app.load_settings", lambda *_: None)
    monkeypatch.setattr("mhg.app.DRIVERS", {"docker": None, provider: lambda mode: (provider, mode)})
    main(["--provider", provider, "--mode", "stop"])
    assert served["driver"] == (provider, "stop")


def test_services_have_no_jobs_client_without_a_session_getter(tmp_path):
    services = build_services(settings(tmp_path), FakeDriver({}), no_post)
    assert services.jobs is None


async def test_jobs_client_authenticates_with_the_agent_api_secret(aiohttp_server, tmp_path):
    seen = []

    async def get_job(request):
        seen.append(request.headers["Authorization"])
        return web.json_response({"job": {"id": "abc123def456"}})

    app = web.Application()
    app.router.add_get("/api/jobs/{job_id}", get_job)
    server = await aiohttp_server(app)
    s = Settings(agents=(AgentConfig("agent-a", "bot-a", "alice", server.port),),
                 master_key=b"m" * 32, state_dir=tmp_path)
    async with aiohttp.ClientSession() as session:
        services = build_services(s, FakeDriver({}), no_post, session_getter=lambda: session)
        await services.jobs.get(services.registry.get("agent-a"), "abc123def456")
    assert seen == [f"Bearer {s.secret('agent-a', API)}"]


async def test_catalogue_survives_a_gateway_restart(aiohttp_client, tmp_path):
    s = settings(tmp_path)
    token = {"Authorization": f"Bearer {s.secret('agent-a', NOUS)}"}
    first = build_services(s, FakeDriver({}), no_post)
    client = await aiohttp_client(build_agent_app(first))
    fire_at = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
    await client.post("/api/agent-cron/provision", headers=token, json={
        "job_id": "j1", "fire_at": fire_at, "agent_callback_url": "http://127.0.0.1:18641"})
    second = build_services(s, FakeDriver({}), no_post)
    second.chronos.restore()
    assert [job.job_id for job in second.chronos.all_jobs()] == ["j1"]
    for job in (*first.chronos.all_jobs(), *second.chronos.all_jobs()):
        job.task.cancel()


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


async def test_catalogue_is_restored_before_the_listeners_start(tmp_path, monkeypatch):
    s = Settings(agents=settings(tmp_path).agents, master_key=b"m" * 32, state_dir=tmp_path,
                 http_port=free_port(), https_port=free_port(), ui_port=free_port())
    listening_at_restore = {}

    def record_restore(self):
        for name, port in (("http", s.http_port), ("https", s.https_port), ("ui", s.ui_port)):
            with socket.socket() as probe:
                listening_at_restore[name] = probe.connect_ex(("127.0.0.1", port)) == 0
        listening_at_restore["done"] = True

    monkeypatch.setattr("mhg.app.ChronosNas.restore", record_restore)
    gateway = asyncio.create_task(serve(s, FakeDriver({})))
    async with asyncio.timeout(10):
        while not listening_at_restore:
            await asyncio.sleep(0.05)
    gateway.cancel()
    await asyncio.gather(gateway, return_exceptions=True)
    assert listening_at_restore == {"http": False, "https": False, "ui": False, "done": True}


async def test_channel_cron_routes_are_served_by_the_ui_app(aiohttp_client, tmp_path):
    s = settings(tmp_path)
    services = build_services(s, FakeDriver({}), no_post)
    client = await signed_in_ui(aiohttp_client, s, services, "alice")
    response = await client.get("/api/channel/crons?bot_id=bot-a")
    assert (response.status, await response.json()) == (200, {"crons": []})


async def test_pages_share_the_stylesheet_served_by_the_ui_app(aiohttp_client, tmp_path):
    s = settings(tmp_path)
    services = build_services(s, FakeDriver({}), no_post)
    alice = await signed_in_ui(aiohttp_client, s, services, "alice")
    admin = await signed_in_ui(aiohttp_client, s, services, ADMIN)
    css = await alice.get("/static/style.css")
    assert css.status == 200 and css.content_type == "text/css"
    assert ".pill" in await css.text()
    for client, page in ((alice, "/login"), (alice, "/channel"), (admin, "/admin")):
        assert '<link rel="stylesheet" href="/static/style.css">' in await (await client.get(page)).text()


async def test_the_agents_port_serves_no_human_route(aiohttp_client, tmp_path):
    services = build_services(settings(tmp_path), FakeDriver({}), no_post)
    agents_port = await aiohttp_client(build_agent_app(services))
    for path in ("/channel", "/admin", "/login", "/api/channel/bots", "/api/channel/transcript?bot_id=bot-a",
                 "/api/channel/crons?bot_id=bot-a", "/api/admin/state", "/static/style.css"):
        assert (await agents_port.get(path)).status == 404, path
    assert (await agents_port.post("/api/admin/agents/agent-a/wake", json={})).status == 404


async def test_every_human_route_needs_a_session(aiohttp_client, tmp_path):
    s = settings(tmp_path)
    services = build_services(s, FakeDriver({"agent-a": MachineStatus.SUSPENDED}), no_post)
    await services.lifecycle.sync_from_machines()
    anonymous = await aiohttp_client(build_ui_app(services, pinned_auth(s)))
    for path in ("/api/channel/bots", "/api/channel/agent?bot_id=bot-a", "/api/channel/transcript?bot_id=bot-a",
                 "/api/channel/crons?bot_id=bot-a", "/api/admin/state"):
        assert (await anonymous.get(path)).status == 401, path
    for path, body in (("/api/channel/messages", {"bot_id": "bot-a", "user_id": "alice", "text": "x"}),
                       ("/api/channel/crons", {"bot_id": "bot-a", "user_id": "alice", "name": "n",
                                               "schedule": "every 3m", "prompt": "p"}),
                       ("/api/admin/agents/agent-a/wake", {})):
        assert (await anonymous.post(path, json=body)).status == 401, path
    assert (await anonymous.delete("/api/channel/crons/abc123def456?bot_id=bot-a",
                                   headers={"Content-Type": "application/json"})).status == 401
    assert services.registry.get("agent-a").buffer == []


async def test_a_signed_in_user_cannot_use_the_admin(aiohttp_client, tmp_path):
    s = settings(tmp_path)
    services = build_services(s, FakeDriver({}), no_post)
    alice = await signed_in_ui(aiohttp_client, s, services, "alice")
    assert (await alice.get("/api/admin/state")).status == 403
    assert (await alice.post("/api/admin/agents/agent-b/wake", json={})).status == 403


def test_the_gateway_prints_each_users_sign_in(tmp_path, capsys):
    s = settings(tmp_path)
    print_logins(s)  # the module-level name, not the one the autouse fixture silences
    out = capsys.readouterr().out
    for user, password in user_passwords(s).items():
        assert f"  {user} / {password}" in out
