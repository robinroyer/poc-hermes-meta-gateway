"""Chat transcripts of the stub channel, keyed by (bot_id, chat_id). Also the sink for
agents' outbound actions: what an agent sends lands in its own bot's chat."""

from __future__ import annotations

import time
import uuid
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass

from mhg.registry import AgentRuntime

_MESSAGE_OPS = {"send", "send_media", "prompt"}


@dataclass
class ChatMessage:
    id: str
    sender: str  # "user" | "agent"
    text: str
    at: float


class Transcripts:
    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self._clock = clock
        self._chats: dict[tuple[str, str], list[ChatMessage]] = defaultdict(list)

    def append(self, bot_id: str, chat_id: str, sender: str, text: str) -> ChatMessage:
        message = ChatMessage(uuid.uuid4().hex[:12], sender, text, self._clock())
        self._chats[(bot_id, chat_id)].append(message)
        return message

    def get(self, bot_id: str, chat_id: str) -> list[ChatMessage]:
        return list(self._chats.get((bot_id, chat_id), []))

    def handle_outbound(self, agent: AgentRuntime, action: dict) -> dict:
        op = action.get("op")
        chat_id = str(action.get("chat_id", ""))
        if op in _MESSAGE_OPS:
            text = action.get("content") or action.get("source_url") or ""
            message = self.append(agent.config.bot_id, chat_id, "agent", text)
            return {"success": True, "message_id": message.id}
        if op == "edit":
            self._edit(agent.config.bot_id, chat_id, action.get("message_id"), action.get("content", ""))
            return {"success": True}
        if op == "get_chat_info":
            return {"success": True, "name": chat_id, "type": "dm"}
        return {"success": True}

    def _edit(self, bot_id: str, chat_id: str, message_id: str | None, text: str) -> None:
        for message in self._chats.get((bot_id, chat_id), []):
            if message.id == message_id:
                message.text = text
