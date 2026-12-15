"""A signed-in session on the gateway's UI port, for the scripts and the end-to-end suite."""

from __future__ import annotations

import http.cookiejar
import json
import urllib.error
import urllib.request

from mhg.auth import user_passwords
from mhg.config import Settings


class UiSession:
    def __init__(self, base_url: str, user: str, password: str) -> None:
        self._base_url = base_url
        self._opener = urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        status, body = self.call("POST", "/api/login", {"user": user, "password": password})
        if status != 200:
            raise PermissionError(f"sign-in refused for {user}: {body}")

    @classmethod
    def signed_in(cls, settings: Settings, user: str) -> UiSession:
        return cls(f"http://localhost:{settings.ui_port}", user, user_passwords(settings)[user])

    def call(self, method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(self._base_url + path, data=data, method=method,
                                         headers={"Content-Type": "application/json"})
        try:
            with self._opener.open(request, timeout=10) as response:
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as error:
            return error.code, json.loads(error.read())
