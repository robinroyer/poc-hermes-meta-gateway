"""Request guards shared by the UI-facing JSON endpoints."""

from __future__ import annotations

from aiohttp import web


def require_json_content_type(request: web.Request) -> None:
    """Refuse non-JSON POSTs: a cross-site form or text/plain POST cannot set this type
    without a CORS preflight, which the gateway never grants."""
    if request.content_type != "application/json":
        raise web.HTTPUnsupportedMediaType(text="Content-Type must be application/json")
