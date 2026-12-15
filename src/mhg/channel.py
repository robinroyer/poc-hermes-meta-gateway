"""Stub messaging channel: one bot per agent, only the bot's owner may talk to it or read its
conversation. The user is the signed-in one (see auth.py), never a field of the request."""

from __future__ import annotations

from pathlib import Path

from aiohttp import web

from mhg.auth import USER
from mhg.http_guards import json_error, read_json_object, string_fields
from mhg.registry import AgentRuntime, Registry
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


def authorize_owner(registry: Registry, bot_id: str, user_id: str, action: str) -> AgentRuntime:
    """The agent behind `bot_id`, provided `user_id` owns it; raises the HTTP refusal otherwise."""
    agent = registry.by_bot(bot_id)
    if agent is None:
        raise json_error(web.HTTPNotFound, f"unknown bot {bot_id}")
    if user_id != agent.config.owner:
        registry.log(agent.id, "channel.rejected", f"{user_id} is not the owner of {bot_id} ({action})")
        what = "gérer les crons de" if action.startswith("cron.") else "parler à"
        raise json_error(web.HTTPForbidden, f"{user_id} n'est pas autorisé à {what} {bot_id}")
    return agent


class ChannelService:
    def __init__(self, registry: Registry, relay: RelayHub, transcripts: Transcripts) -> None:
        self._registry = registry
        self._relay = relay
        self._transcripts = transcripts

    def add_routes(self, app: web.Application) -> None:
        app.router.add_post("/api/channel/messages", self._post)
        app.router.add_get("/api/channel/transcript", self._transcript)
        app.router.add_get("/api/channel/agent", self._agent_status)
        app.router.add_get("/api/channel/bots", self._bots)
        app.router.add_get("/channel", self._channel)

    async def _channel(self, _: web.Request) -> web.Response:
        return web.FileResponse(PAGE)

    async def _post(self, request: web.Request) -> web.Response:
        bot_id, text = string_fields(await read_json_object(request), "bot_id", "text")
        user_id = request[USER]
        agent = authorize_owner(self._registry, bot_id, user_id, "message")
        message = self._transcripts.append(bot_id, user_id, "user", text)
        await self._relay.deliver(agent, message_event(message.id, user_id, text))
        return web.json_response({"message_id": message.id, "agent_state": str(agent.state)}, status=202)

    async def _bots(self, request: web.Request) -> web.Response:
        """The signed-in user's own bots."""
        user_id = request[USER]
        bots = [{"bot_id": a.config.bot_id, "agent_id": a.id}
                for a in self._registry.all() if a.config.owner == user_id]
        return web.json_response({"user": user_id, "bots": bots})

    async def _agent_status(self, request: web.Request) -> web.Response:
        """Which agent answers this bot and whether it is awake — read-only, never wakes it."""
        agent = self._owned_bot(request, "status")
        return web.json_response({"agent_id": agent.id, "owner": agent.config.owner,
                                  "state": str(agent.state), "buffered": len(agent.buffer)})

    async def _transcript(self, request: web.Request) -> web.Response:
        agent = self._owned_bot(request, "transcript")
        messages = self._transcripts.get(agent.config.bot_id, request[USER])
        return web.json_response({"messages": [vars(m) for m in messages]})

    def _owned_bot(self, request: web.Request, action: str) -> AgentRuntime:
        if "bot_id" not in request.query:
            raise json_error(web.HTTPBadRequest, "missing bot_id")
        return authorize_owner(self._registry, request.query["bot_id"], request[USER], action)
