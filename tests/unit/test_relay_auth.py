import base64
import hashlib
import hmac

from mhg.relay_auth import make_upgrade_token, verify_upgrade_token


def hermes_token(gateway_id: str, secret: str, exp: int) -> str:
    """Byte-for-byte copy of hermes gateway/relay/auth.py make_token."""
    signed = f"{gateway_id}:{exp}"
    sig = hmac.new(secret.encode(), signed.encode(), hashlib.sha256).hexdigest()
    return base64.urlsafe_b64encode(f"{signed}:{sig}".encode()).decode().rstrip("=")


def secrets_of(mapping):
    return mapping.get


def test_accepts_a_token_minted_like_hermes():
    token = hermes_token("agent-a", "s3cret", exp=2_000)
    assert verify_upgrade_token(token, secrets_of({"agent-a": "s3cret"}), now=1_000) == "agent-a"


def test_rejects_expired_wrong_secret_unknown_and_garbage():
    token = hermes_token("agent-a", "s3cret", exp=2_000)
    assert verify_upgrade_token(token, secrets_of({"agent-a": "s3cret"}), now=3_000) is None
    assert verify_upgrade_token(token, secrets_of({"agent-a": "other"}), now=1_000) is None
    assert verify_upgrade_token(token, secrets_of({}), now=1_000) is None
    assert verify_upgrade_token("%%%", secrets_of({"agent-a": "s3cret"}), now=1_000) is None


def test_roundtrip_with_our_own_maker():
    token = make_upgrade_token("agent-b", "k", now=100)
    assert verify_upgrade_token(token, secrets_of({"agent-b": "k"}), now=200) == "agent-b"
