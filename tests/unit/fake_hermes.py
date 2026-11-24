"""Scripted stand-in for a Hermes gateway's relay transport (client side of /relay)."""

from __future__ import annotations

import json

from mhg.relay_auth import make_upgrade_token


class FakeHermes:
    def __init__(self, client, agent_id: str, secret: str, bot_id: str):
        self._client = client
        self.agent_id, self.secret, self.bot_id = agent_id, secret, bot_id
        self.ws = None
        self._pending: list[dict] = []

    async def connect(self, token: str | None = None) -> None:
        token = token or make_upgrade_token(self.agent_id, self.secret)
        self.ws = await self._client.ws_connect(
            "/relay", headers={"Authorization": f"Bearer {token}"}
        )

    async def send(self, frame: dict) -> None:
        await self.ws.send_str(json.dumps(frame) + "\n")

    async def recv(self, timeout: float = 2.0) -> dict:
        while not self._pending:
            msg = await self.ws.receive(timeout=timeout)
            if msg.type.name != "TEXT":
                return {"type": "_closed", "code": self.ws.close_code}
            assert msg.data.endswith("\n"), "every relay frame must end with a newline"
            self._pending += [json.loads(line) for line in msg.data.splitlines() if line]
        return self._pending.pop(0)

    async def handshake(self) -> dict:
        await self.send({"type": "hello", "platform": "telegram", "botId": self.bot_id})
        return await self.recv()
