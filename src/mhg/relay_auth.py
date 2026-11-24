"""Relay WS-upgrade bearer, byte-compatible with Hermes gateway/relay/auth.py.

token = base64url_nopad(f"{gateway_id}:{exp}:{hex(HMAC_SHA256(secret, f'{gateway_id}:{exp}'))}")
exp == 0 means "never expires".
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import time
from collections.abc import Callable


def _sign(payload: str, secret: str) -> str:
    return hmac.new(secret.encode(), payload.encode(), hashlib.sha256).hexdigest()


def make_upgrade_token(
    gateway_id: str, secret: str, ttl_seconds: int = 300, now: float | None = None
) -> str:
    exp = int(now if now is not None else time.time()) + ttl_seconds
    signed = f"{gateway_id}:{exp}"
    raw = f"{signed}:{_sign(signed, secret)}".encode()
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def verify_upgrade_token(
    token: str, secret_for: Callable[[str], str | None], now: float | None = None
) -> str | None:
    """Return the authenticated gateway id, or None."""
    try:
        raw = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode()
        gateway_id, exp_text, signature = raw.rsplit(":", 2)
        exp = int(exp_text)
    except (binascii.Error, UnicodeDecodeError, ValueError):
        return None
    secret = secret_for(gateway_id)
    if secret is None:
        return None
    if not hmac.compare_digest(signature, _sign(f"{gateway_id}:{exp_text}", secret)):
        return None
    current = now if now is not None else time.time()
    if exp != 0 and exp < current:
        return None
    return gateway_id
