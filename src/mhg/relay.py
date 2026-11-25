"""Relay connector side (Hermes relay-connector-contract v1), one WS session per agent.

Inbound is delivered live when the agent's session is live; otherwise it is buffered and
replayed in order, ack-gated, after the next handshake."""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

from aiohttp import WSMsgType, web

from mhg.lifecycle import Lifecycle
from mhg.registry import AgentRuntime, BufferedEvent, Registry, State, clip
from mhg.relay_auth import verify_upgrade_token
from mhg.transcripts import reply_text

logger = logging.getLogger(__name__)

DESCRIPTOR = {
    "contract_version": 1,
    "platform": "telegram",
    "label": "Stub",
    "max_message_length": 4096,
    "supports_draft_streaming": False,
    "supports_edit": False,
    "supports_threads": False,
    "markdown_dialect": "plain",
    "len_unit": "chars",
    "supported_ops": ["send", "typing", "get_chat_info"],
}

CLOSE_UNAUTHORIZED = 4401
CLOSE_WRONG_BOT = 4403


class OutboundSink(Protocol):
    def handle_outbound(self, agent: AgentRuntime, action: dict) -> dict: ...


@dataclass
class _Session:
    agent: AgentRuntime
    ws: web.WebSocketResponse
    live: bool = False
    idle: bool = False  # Hermes sent going_idle: this session never becomes live again
    in_flight: str | None = None  # bufferId awaiting its inbound_ack


async def _send(ws: web.WebSocketResponse, frame: dict) -> None:
    await ws.send_str(json.dumps(frame) + "\n")


class RelayHub:
    def __init__(
        self,
        registry: Registry,
        lifecycle: Lifecycle,
        sink: OutboundSink,
        secret_for: Callable[[str], str | None],
    ) -> None:
        self._registry = registry
        self._lifecycle = lifecycle
        self._sink = sink
        self._secret_for = secret_for
        self._sessions: dict[str, _Session] = {}
        self._handlers = {
            "hello": self._on_hello,
            "outbound": self._on_outbound,
            "going_idle": self._on_going_idle,
            "inbound_ack": self._on_inbound_ack,
            "interrupt": self._on_interrupt,
        }

    def add_routes(self, app: web.Application) -> None:
        app.router.add_get("/relay", self._handle_ws)
        app.router.add_post("/relay/policy", self._accept_policy)

    def is_connected(self, agent_id: str) -> bool:
        return agent_id in self._sessions

    async def deliver(self, agent: AgentRuntime, event: dict) -> None:
        self._registry.touch(agent)
        session = self._sessions.get(agent.id)
        if session and session.live and await self._try_send_live(session, event):
            self._log_message(agent, event, "live")
            return
        agent.buffer.append(BufferedEvent(uuid.uuid4().hex, event))
        self._log_message(agent, event, "buffered")
        self._lifecycle.ensure_awake(agent, "message")

    def _log_message(self, agent: AgentRuntime, event: dict, outcome: str) -> None:
        user = event["source"]["user_id"]
        text = clip(event.get("text", ""))
        self._registry.log(agent.id, "channel.message",
                           f"{user} → {agent.config.bot_id}: {text} ({outcome})")

    async def _try_send_live(self, session: _Session, event: dict) -> bool:
        try:
            await _send(session.ws, {"type": "inbound", "event": event})
        except (ConnectionError, RuntimeError) as exc:
            session.live = False
            self._registry.log(session.agent.id, "error", f"live send failed: {exc}")
            return False
        return True

    async def _accept_policy(self, request: web.Request) -> web.Response:
        return web.json_response({"ok": True})

    async def _handle_ws(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        agent = self._authenticate(request)
        if agent is None:
            await ws.close(code=CLOSE_UNAUTHORIZED, message=b"unauthorized")
            return ws
        session = await self._open_session(agent, ws)
        try:
            async for message in ws:
                if message.type == WSMsgType.TEXT:
                    await self._on_text(session, message.data)
        finally:
            self._close_session(session)
        return ws

    def _authenticate(self, request: web.Request) -> AgentRuntime | None:
        header = request.headers.get("Authorization", "")
        token = header.removeprefix("Bearer ").strip()
        agent_id = verify_upgrade_token(token, self._secret_for) if token else None
        return self._registry.find(agent_id) if agent_id else None

    async def _open_session(self, agent: AgentRuntime, ws: web.WebSocketResponse) -> _Session:
        previous = self._sessions.get(agent.id)
        session = _Session(agent, ws)
        self._sessions[agent.id] = session
        if previous:
            await previous.ws.close()
        return session

    def _close_session(self, session: _Session) -> None:
        agent = session.agent
        if self._sessions.get(agent.id) is not session:
            return
        del self._sessions[agent.id]
        if agent.state in (State.RUNNING, State.STARTING):
            self._registry.set_state(agent, State.STARTING, "relay socket closed")
        self._registry.log(agent.id, "relay.closed", f"socket closed (state: {agent.state})")

    async def _on_text(self, session: _Session, data: str) -> None:
        for line in data.splitlines():
            if not line.strip():
                continue
            try:
                frame = json.loads(line)
            except json.JSONDecodeError:
                logger.warning("relay: malformed frame from %s", session.agent.id)
                continue
            if not isinstance(frame, dict):
                logger.warning("relay: non-object frame from %s", session.agent.id)
                continue
            if self._sessions.get(session.agent.id) is not session:
                return
            handler = self._handlers.get(frame.get("type"))
            if handler:
                await handler(session, frame)

    async def _on_hello(self, session: _Session, frame: dict) -> None:
        agent = session.agent
        if frame.get("botId") != agent.config.bot_id:
            self._registry.log(agent.id, "error", f"hello for foreign bot {frame.get('botId')}")
            await session.ws.close(code=CLOSE_WRONG_BOT, message=b"bot mismatch")
            return
        await _send(session.ws, {"type": "descriptor", "descriptor": DESCRIPTOR})
        self._registry.log(agent.id, "relay.connected", f"handshake ({agent.config.bot_id})")
        self._lifecycle.note_connected(agent.id)
        await self._drain_next(session)

    async def _drain_next(self, session: _Session) -> None:
        agent = session.agent
        if session.idle:
            return
        if not agent.buffer:
            session.live, session.in_flight = True, None
            self._registry.set_state(agent, State.RUNNING, "relay connected")
            return
        head = agent.buffer[0]
        session.in_flight = head.buffer_id
        await _send(session.ws, {"type": "inbound", "event": head.event, "bufferId": head.buffer_id})

    async def _on_inbound_ack(self, session: _Session, frame: dict) -> None:
        buffer_id = frame.get("bufferId")
        agent = session.agent
        if session.in_flight is None or buffer_id != session.in_flight:
            return
        if not agent.buffer or agent.buffer[0].buffer_id != buffer_id:
            return
        agent.buffer.pop(0)
        self._registry.log(agent.id, "relay.drained", buffer_id[:8])
        await self._drain_next(session)

    async def _on_outbound(self, session: _Session, frame: dict) -> None:
        self._registry.touch(session.agent)
        action = frame.get("action")
        try:
            result = self._sink.handle_outbound(session.agent, action if isinstance(action, dict) else {})
        except Exception as exc:  # a faulty sink must not kill the relay session
            logger.exception("relay: outbound sink failed for %s", session.agent.id)
            result = {"success": False, "error": str(exc)}
        self._log_reply(session.agent, action, result)
        await _send(session.ws, {
            "type": "outbound_result", "requestId": frame.get("requestId"), "result": result,
        })

    def _log_reply(self, agent: AgentRuntime, action: object, result: dict) -> None:
        text = reply_text(action) if isinstance(action, dict) else None
        if text is None or not result.get("success"):
            return
        chat_id = action.get("chat_id", "")
        self._registry.log(agent.id, "channel.reply",
                           f"{agent.config.bot_id} → {chat_id}: {clip(text)}")

    async def _on_going_idle(self, session: _Session, frame: dict) -> None:
        session.live, session.idle = False, True
        self._registry.set_state(session.agent, State.DRAINING, "going_idle")
        await _send(session.ws, {"type": "going_idle_ack"})
        self._registry.log(session.agent.id, "idle.going_idle", "Hermes announced idle (ack sent)")

    async def _on_interrupt(self, session: _Session, frame: dict) -> None:
        self._registry.log(session.agent.id, "interrupt", str(frame.get("session_key")))
