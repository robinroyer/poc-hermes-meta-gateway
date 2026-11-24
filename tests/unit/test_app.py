import asyncio
import ssl
from pathlib import Path

import aiohttp
from aiohttp.test_utils import TestServer

from mhg.app import build_http_app, build_https_app, build_services, main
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


def test_gateway_binds_loopback_by_default(monkeypatch):
    bound = {}

    async def fake_serve(settings, driver, host):
        bound["host"] = host

    monkeypatch.setattr("mhg.app.serve", fake_serve)
    monkeypatch.setattr("mhg.app.load_settings", lambda *_: None)
    monkeypatch.setattr("mhg.app.DockerDriver", lambda mode: None)
    main([])
    assert bound["host"] == "127.0.0.1"
