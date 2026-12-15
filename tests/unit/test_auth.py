from aiohttp import web

from mhg.auth import ADMIN, COOKIE, USER, Auth, user_passwords
from mhg.config import AgentConfig, Settings

PASSWORDS = {"alice": "alice-pw", "bob": "bob-pw", ADMIN: "admin-pw"}
JSON = {"Content-Type": "application/json"}
TEST_HOST = "127.0.0.1"  # the aiohttp test client's host; the gateway pins its UI to localhost


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


async def whoami(request: web.Request) -> web.Response:
    return web.json_response({"user": request[USER]})


async def ui_client(aiohttp_client, ui_host: str = TEST_HOST, clock: Clock | None = None):
    app = web.Application()
    Auth(PASSWORDS, ui_host=ui_host, ttl_s=3600, clock=clock or Clock()).add_routes(app)
    for path in ("/channel", "/admin", "/api/channel/bots", "/api/admin/state"):
        app.router.add_get(path, whoami)
    app.router.add_get("/static/style.css", whoami)
    return await aiohttp_client(app)


async def sign_in(client, user: str, password: str):
    return await client.post("/api/login", json={"user": user, "password": password})


async def test_api_without_a_session_is_refused(aiohttp_client):
    client = await ui_client(aiohttp_client)
    for path in ("/api/channel/bots", "/api/admin/state", "/api/me"):
        response = await client.get(path)
        assert response.status == 401 and (await response.json())["error"] == "connexion requise"


async def test_pages_without_a_session_redirect_to_the_sign_in(aiohttp_client):
    client = await ui_client(aiohttp_client)
    for path in ("/channel", "/admin", "/"):  # "/" too: it sends each user to their home
        response = await client.get(path, allow_redirects=False)
        assert (response.status, response.headers["Location"]) == (302, "/login")


async def test_the_sign_in_page_and_static_files_are_public(aiohttp_client):
    client = await ui_client(aiohttp_client)
    assert (await client.get("/login")).status == 200
    assert (await client.get("/static/style.css")).status != 401


async def test_a_signed_in_user_is_the_session_user(aiohttp_client):
    client = await ui_client(aiohttp_client)
    response = await sign_in(client, "alice", "alice-pw")
    assert response.status == 200
    cookie = response.cookies[COOKIE]
    assert cookie["httponly"] and cookie["samesite"] == "Strict"
    assert await (await client.get("/api/channel/bots")).json() == {"user": "alice"}
    assert await (await client.get("/api/me")).json() == {"user": "alice"}


async def test_a_wrong_password_or_an_unknown_user_is_refused(aiohttp_client):
    client = await ui_client(aiohttp_client)
    for user, password in (("alice", "bob-pw"), ("mallory", "x"), ("alice", "")):
        response = await sign_in(client, user, password)
        assert response.status == 401 and COOKIE not in response.cookies
    assert (await client.get("/api/channel/bots")).status == 401


async def test_the_sign_in_only_accepts_json(aiohttp_client):
    client = await ui_client(aiohttp_client)
    response = await client.post("/api/login", data="user=alice&password=alice-pw",
                                 headers={"Content-Type": "application/x-www-form-urlencoded"})
    assert response.status == 415


async def test_only_the_admin_reaches_the_admin(aiohttp_client):
    client = await ui_client(aiohttp_client)
    await sign_in(client, "alice", "alice-pw")
    response = await client.get("/api/admin/state")
    assert response.status == 403 and (await response.json())["error"] == "réservé à l'admin"
    assert (await client.get("/admin")).status == 403
    await sign_in(client, ADMIN, "admin-pw")
    assert await (await client.get("/api/admin/state")).json() == {"user": ADMIN}


async def test_an_unknown_session_token_is_refused(aiohttp_client):
    client = await ui_client(aiohttp_client)
    for token in ("garbage", "alice", ""):
        client.session.cookie_jar.update_cookies({COOKIE: token})
        assert (await client.get("/api/me")).status == 401


async def test_a_session_expires(aiohttp_client):
    clock = Clock()
    client = await ui_client(aiohttp_client, clock=clock)
    await sign_in(client, "alice", "alice-pw")
    clock.now = 3599
    assert (await client.get("/api/me")).status == 200
    clock.now = 3600
    assert (await client.get("/api/me")).status == 401


async def test_sign_out_revokes_the_session_token_on_the_server(aiohttp_client):
    client = await ui_client(aiohttp_client)
    token = (await sign_in(client, "alice", "alice-pw")).cookies[COOKIE].value
    await client.post("/api/logout", headers=JSON)
    assert (await client.get("/api/me")).status == 401
    client.session.cookie_jar.update_cookies({COOKIE: token})  # a copy of the cookie replayed
    assert (await client.get("/api/me")).status == 401


async def test_the_root_sends_each_user_to_their_home(aiohttp_client):
    client = await ui_client(aiohttp_client)
    for user, home in (("alice", "/channel"), (ADMIN, "/admin")):
        response = await sign_in(client, user, PASSWORDS[user])
        assert (await response.json())["home"] == home
        assert (await client.get("/", allow_redirects=False)).headers["Location"] == home


async def test_the_ui_only_answers_on_its_own_host_name(aiohttp_client):
    """Cookies ignore ports: a session cookie set on 127.0.0.1 would also reach the agents' web
    UIs, opened on 127.0.0.1, so the UI refuses to run there."""
    client = await ui_client(aiohttp_client, ui_host="localhost")
    page = await client.get("/login?next=x", allow_redirects=False)
    assert page.status == 302 and page.headers["Location"].startswith("http://localhost:")
    assert page.headers["Location"].endswith("/login?next=x")
    response = await sign_in(client, "alice", "alice-pw")
    assert response.status == 421 and COOKIE not in response.cookies


def test_users_are_the_bot_owners_and_the_admin_with_distinct_derived_passwords(tmp_path):
    agents = (AgentConfig("agent-a", "bot-a", "alice", 18641), AgentConfig("agent-b", "bot-b", "bob", 18642))
    settings = Settings(agents=agents, master_key=b"m" * 32, state_dir=tmp_path)
    passwords = user_passwords(settings)
    assert list(passwords) == ["admin", "alice", "bob"]
    assert len(set(passwords.values())) == 3 and all(len(p) == 16 for p in passwords.values())
    other_key = Settings(agents=agents, master_key=b"k" * 32, state_dir=tmp_path)
    assert user_passwords(other_key)["alice"] != passwords["alice"]
