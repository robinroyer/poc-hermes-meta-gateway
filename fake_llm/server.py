"""Deterministic OpenAI-compatible chat server: replies "[<model>] reçu : <last user text>"."""

from __future__ import annotations

import json
import time
import uuid

from aiohttp import web

MAX_ECHO = 300
# Paragraphs Hermes adds around the user text it sends to the LLM (notes, cron run preamble).
HERMES_NOTE_PREFIXES = ("[System note:", "[Runtime note:", "[IMPORTANT:", "[CURRENT RUN TIME:")


def _text_of(content) -> str:
    if isinstance(content, list):
        return " ".join(part.get("text", "") for part in content if isinstance(part, dict))
    return str(content or "")


def _without_hermes_notes(text: str) -> str:
    paragraphs = text.split("\n\n")
    kept = [p for p in paragraphs if not p.lstrip().startswith(HERMES_NOTE_PREFIXES)]
    return "\n\n".join(kept)


def reply_for(body: dict) -> str:
    users = [m for m in body.get("messages", []) if m.get("role") == "user"]
    last = _without_hermes_notes(_text_of(users[-1]["content"])) if users else ""
    return f"[{body.get('model', '?')}] reçu : {last.strip()[:MAX_ECHO]}"


def _chunk(cid: str, model: str, delta: dict, finish: str | None = None) -> str:
    payload = {"id": cid, "object": "chat.completion.chunk", "created": int(time.time()),
               "model": model, "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
    return f"data: {json.dumps(payload)}\n\n"


async def completions(request: web.Request) -> web.StreamResponse:
    body = await request.json()
    model, text, cid = body.get("model", "?"), reply_for(body), f"chatcmpl-{uuid.uuid4().hex}"
    if not body.get("stream"):
        return web.json_response({
            "id": cid, "object": "chat.completion", "created": int(time.time()), "model": model,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": text},
                         "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
        })
    response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
    await response.prepare(request)
    for delta, finish in (({"role": "assistant"}, None), ({"content": text}, None), ({}, "stop")):
        await response.write(_chunk(cid, model, delta, finish).encode())
    await response.write(b"data: [DONE]\n\n")
    await response.write_eof()
    return response


async def models(_: web.Request) -> web.Response:
    return web.json_response({"object": "list", "data": [{"id": "fake", "object": "model"}]})


def build_app() -> web.Application:
    app = web.Application()
    app.router.add_post("/v1/chat/completions", completions)
    app.router.add_get("/v1/models", models)
    return app


if __name__ == "__main__":
    web.run_app(build_app(), port=8000)
