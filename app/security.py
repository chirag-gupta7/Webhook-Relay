import hashlib
import hmac
import re

_SIGNATURE_RE = re.compile(r"^sha256=([0-9a-fA-F]{64})$")


def verify_signature(secret: str, raw_body: bytes, received_signature: str) -> bool:
    """Verify a GitHub ``X-Hub-Signature-256`` header against the raw body."""
    if not secret or not raw_body or not received_signature:
        return False

    match = _SIGNATURE_RE.match(received_signature.strip())
    if match is None:
        return False

    expected = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, match.group(1).lower())


def sign_body(secret: str, raw_body: bytes) -> str:
    """Produce a GitHub-compatible signature (used by tests and demo scripts)."""
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"
