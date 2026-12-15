"""Human sign-in for the channel and the admin: one password per user, derived from the master
key, and a server-side session behind a cookie. Every UI route needs a session; the admin needs
the admin user.

Users are the bot owners of agents.yaml plus `admin`. The UI is only served under the host name
`localhost`: browsers scope cookies by host name but not by port, and the agents' own web UIs
are opened on 127.0.0.1, so they never receive the session cookie."""

from __future__ import annotations

import hmac
import logging
import secrets
import time
from collections.abc import Callable
from pathlib import Path

from aiohttp import web

from mhg.config import LOGIN, Settings
from mhg.http_guards import json_error, read_json_object, string_fields

logger = logging.getLogger(__name__)

ADMIN = "admin"
UI_HOST = "localhost"  # never the host the agents' web UIs are opened on (see admin.dashboard_url)
USER = web.RequestKey("user", str)  # the signed-in user, set on every authenticated request
COOKIE = "mhg_session"
SESSION_TTL_S = 12 * 3600
PASSWORD_CHARS = 16  # 64 bits of the derived secret: enough for a POC, short enough to type
PUBLIC_PATHS = {"/login", "/api/login"}
PUBLIC_PREFIX = "/static/"
ADMIN_PREFIXES = ("/admin", "/api/admin/")
LOGIN_PAGE = Path(__file__).parent / "web" / "login.html"


def user_passwords(settings: Settings) -> dict[str, str]:
    users = {agent.owner for agent in settings.agents} | {ADMIN}
    return {user: settings.secret(user, LOGIN)[:PASSWORD_CHARS] for user in sorted(users)}


def home_of(user: str) -> str:
    return "/admin" if user == ADMIN else "/channel"


class Auth:
    def __init__(self, passwords: dict[str, str], ui_host: str = UI_HOST, ttl_s: float = SESSION_TTL_S,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self._passwords = passwords
        self._ui_host = ui_host
        self._ttl_s = ttl_s
        self._clock = clock
        self._sessions: dict[str, tuple[str, float]] = {}  # token -> (user, expiry)

    @classmethod
    def from_settings(cls, settings: Settings) -> Auth:
        return cls(user_passwords(settings))

    def add_routes(self, app: web.Application) -> None:
        app.middlewares.append(self._require_session)
        app.router.add_get("/", self._home)
        app.router.add_get("/login", self._login_page)
        app.router.add_post("/api/login", self._login)
        app.router.add_post("/api/logout", self._logout)
        app.router.add_get("/api/me", self._me)

    def session_user(self, request: web.Request) -> str | None:
        session = self._sessions.get(request.cookies.get(COOKIE, ""))
        if session is None:
            return None
        user, expiry = session
        return user if self._clock() < expiry else None

    @web.middleware
    async def _require_session(self, request: web.Request, handler) -> web.StreamResponse:
        if request.url.host != self._ui_host:
            raise self._to_ui_host(request)
        if request.path in PUBLIC_PATHS or request.path.startswith(PUBLIC_PREFIX):
            return await handler(request)
        user = self.session_user(request)
        if user is None:
            raise _refusal(request, web.HTTPUnauthorized, "connexion requise")
        if request.path.startswith(ADMIN_PREFIXES) and user != ADMIN:
            raise _refusal(request, web.HTTPForbidden, "réservé à l'admin")
        request[USER] = user
        return await handler(request)

    def _to_ui_host(self, request: web.Request) -> web.HTTPException:
        if request.path.startswith("/api/") or request.method != "GET":
            return json_error(web.HTTPMisdirectedRequest, f"utilisez http://{self._ui_host}")
        return web.HTTPFound(str(request.url.with_host(self._ui_host)))

    async def _home(self, request: web.Request) -> web.StreamResponse:
        raise web.HTTPFound(home_of(request[USER]))

    async def _login_page(self, _: web.Request) -> web.StreamResponse:
        return web.FileResponse(LOGIN_PAGE)

    async def _login(self, request: web.Request) -> web.Response:
        user, password = string_fields(await read_json_object(request), "user", "password")
        expected = self._passwords.get(user)
        if expected is None or not hmac.compare_digest(password.encode(), expected.encode()):
            logger.warning("refused sign-in for %r", user)
            raise json_error(web.HTTPUnauthorized, "identifiant ou mot de passe incorrect")
        token = secrets.token_urlsafe(32)
        self._sessions[token] = (user, self._clock() + self._ttl_s)
        response = web.json_response({"user": user, "home": home_of(user)})
        response.set_cookie(COOKIE, token, max_age=int(self._ttl_s), path="/", httponly=True,
                            samesite="Strict")
        return response

    async def _logout(self, request: web.Request) -> web.Response:
        self._sessions.pop(request.cookies.get(COOKIE, ""), None)
        response = web.json_response({"user": None})
        response.del_cookie(COOKIE, path="/")
        return response

    async def _me(self, request: web.Request) -> web.Response:
        return web.json_response({"user": request[USER]})


def _refusal(request: web.Request, error_class: type[web.HTTPException], message: str) -> web.HTTPException:
    if request.path.startswith("/api/"):
        return json_error(error_class, message)
    if error_class is web.HTTPUnauthorized:
        return web.HTTPFound("/login")
    return error_class(text=message)
