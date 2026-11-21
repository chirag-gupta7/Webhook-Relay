import hmac

from app.security import sign_body, verify_signature

SECRET = "top-secret"
BODY = b'{"action": "opened"}'


def test_valid_signature_is_accepted():
    assert verify_signature(SECRET, BODY, sign_body(SECRET, BODY)) is True


def test_invalid_signature_is_rejected():
    signature = "sha256=" + "0" * 64
    assert verify_signature(SECRET, BODY, signature) is False


def test_missing_signature_is_rejected():
    assert verify_signature(SECRET, BODY, "") is False


def test_malformed_signatures_are_rejected():
    assert verify_signature(SECRET, BODY, "sha1=deadbeef") is False
    assert verify_signature(SECRET, BODY, "sha256=not-hex") is False
    assert verify_signature(SECRET, BODY, "sha256=" + "a" * 63) is False
    assert verify_signature(SECRET, BODY, sign_body(SECRET, BODY).upper()) is False


def test_empty_secret_or_body_is_rejected():
    assert verify_signature("", BODY, sign_body("", BODY)) is False
    assert verify_signature(SECRET, b"", sign_body(SECRET, b"")) is False


def test_uppercase_hex_digits_are_accepted():
    signature = sign_body(SECRET, BODY)
    prefix, digest = signature.split("=", 1)
    assert verify_signature(SECRET, BODY, f"{prefix}={digest.upper()}") is True


def test_comparison_uses_constant_time_compare(monkeypatch):
    calls = []
    real_compare = hmac.compare_digest

    def spy(left, right):
        calls.append((left, right))
        return real_compare(left, right)

    monkeypatch.setattr(hmac, "compare_digest", spy)
    assert verify_signature(SECRET, BODY, sign_body(SECRET, BODY)) is True
    assert len(calls) == 1


def test_signature_changes_with_body():
    other_signature = sign_body(SECRET, b'{"action": "closed"}')
    assert verify_signature(SECRET, BODY, other_signature) is False
