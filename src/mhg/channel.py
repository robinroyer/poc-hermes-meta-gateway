"""Stub messaging channel: one bot per agent, only the bot's owner may talk to it."""

from __future__ import annotations

from pathlib import Path

from aiohttp import web

from mhg.http_guards import require_json_content_type
from mhg.registry import Registry
from mhg.relay import RelayHub
from mhg.transcripts import Transcripts

PAGE = Path(__file__).parent / "web" / "channel.html"


def message_event(message_id: str, user_id: str, text: str) -> dict:
    """A Telegram-like DM, normalized as a relay MessageEvent (contract §3)."""
    return {
        "text": text,
        "message_type": "text",
        "message_id": message_id,
        "source": {
            "platform": "telegram",
            "chat_id": user_id,
            "chat_type": "dm",
            "user_id": user_id,
            "user_name": user_id,
            "message_id": message_id,
        },
    }


class ChannelService:
    def __init__(self, registry: Registry, relay: RelayHub, transcripts: Transcripts) -> None:
        self._registry = registry
        self._relay = relay
        self._transcripts = transcripts

    async def post_message(self, bot_id: str, user_id: str, text: str) -> tuple[int, dict]:
        agent = self._registry.by_bot(bot_id)
        if agent is None:
            return 404, {"error": f"unknown bot {bot_id}"}
        if user_id != agent.config.owner:
            self._registry.log(agent.id, "channel.rejected", f"{user_id} is not the owner of {bot_id} (message)")
            return 403, {"error": f"{user_id} n'est pas autorisé à parler à {bot_id}"}
        message = self._transcripts.append(bot_id, user_id, "user", text)
        await self._relay.deliver(agent, message_event(message.id, user_id, text))
        return 202, {"message_id": message.id, "agent_state": str(agent.state)}

    def add_routes(self, app: web.Application) -> None:
        app.router.add_post("/api/channel/messages", self._post)
        app.router.add_get("/api/channel/transcript", self._transcript)
        app.router.add_get("/channel", self._channel)

    async def _channel(self, _: web.Request) -> web.Response:
        return web.FileResponse(PAGE)

    async def _post(self, request: web.Request) -> web.Response:
        require_json_content_type(request)
        try:
            body = await request.json()
        except (ValueError, web.HTTPBadRequest):
            return web.json_response({"error": "invalid JSON"}, status=400)
        if not isinstance(body, dict):
            return web.json_response({"error": "body must be an object"}, status=400)
        try:
            bot_id, user_id, text = body["bot_id"], body["user_id"], body["text"]
        except KeyError as missing:
            return web.json_response({"error": f"missing {missing}"}, status=400)
        if not isinstance(bot_id, str) or not isinstance(user_id, str) or not isinstance(text, str):
            return web.json_response({"error": "bot_id, user_id, and text must be strings"}, status=400)
        status, payload = await self.post_message(bot_id, user_id, text)
        return web.json_response(payload, status=status)

    async def _transcript(self, request: web.Request) -> web.Response:
        if "bot_id" not in request.query or "user_id" not in request.query:
            return web.json_response({"error": "missing bot_id or user_id"}, status=400)
        messages = self._transcripts.get(request.query["bot_id"], request.query["user_id"])
        return web.json_response({"messages": [vars(m) for m in messages]})
