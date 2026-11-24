"""Request guards shared by the UI-facing JSON endpoints."""

from __future__ import annotations

import json

from aiohttp import web


def require_json_content_type(request: web.Request) -> None:
    """Refuse non-JSON POSTs: a cross-site form or text/plain POST cannot set this type
    without a CORS preflight, which the gateway never grants."""
    if request.content_type != "application/json":
        raise web.HTTPUnsupportedMediaType(text="Content-Type must be application/json")


def json_error(error_class: type[web.HTTPException], message: str) -> web.HTTPException:
    return error_class(text=json.dumps({"error": message}), content_type="application/json")


async def read_json_object(request: web.Request) -> dict:
    require_json_content_type(request)
    try:
        body = await request.json()
    except ValueError:
        raise json_error(web.HTTPBadRequest, "invalid JSON") from None
    if not isinstance(body, dict):
        raise json_error(web.HTTPBadRequest, "body must be an object")
    return body


def string_fields(body: dict, *names: str) -> list[str]:
    missing = [name for name in names if name not in body]
    if missing:
        raise json_error(web.HTTPBadRequest, f"missing {missing[0]!r}")
    values = [body[name] for name in names]
    if not all(isinstance(value, str) for value in values):
        raise json_error(web.HTTPBadRequest, f"{', '.join(names)} must be strings")
    return values
