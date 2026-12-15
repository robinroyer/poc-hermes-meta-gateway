import asyncio

import pytest
from aiohttp.test_utils import TestServer

from mhg.app import build_services, build_ui_app
from mhg.auth import Auth, user_passwords
from mhg.machines.fake import FakeDriver
from mhg.ui_client import UiSession
from tests.unit.test_app import no_post, settings


@pytest.fixture
async def ui_base_url(tmp_path):
    s = settings(tmp_path)
    server = TestServer(build_ui_app(build_services(s, FakeDriver({}), no_post), Auth.from_settings(s)))
    await server.start_server()
    yield s, f"http://localhost:{server.port}"
    await server.close()


async def test_a_session_keeps_the_sign_in_cookie_across_calls(ui_base_url):
    s, base_url = ui_base_url
    session = await asyncio.to_thread(UiSession, base_url, "alice", user_passwords(s)["alice"])
    status, body = await asyncio.to_thread(session.call, "GET", "/api/channel/bots")
    assert (status, body["user"]) == (200, "alice")
    assert (await asyncio.to_thread(session.call, "GET", "/api/admin/state"))[0] == 403


async def test_a_refused_sign_in_raises(ui_base_url):
    _, base_url = ui_base_url
    with pytest.raises(PermissionError, match="sign-in refused for alice"):
        await asyncio.to_thread(UiSession, base_url, "alice", "wrong")
