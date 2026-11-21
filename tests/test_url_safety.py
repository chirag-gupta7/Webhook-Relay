import socket

import pytest

from app.url_safety import (
    DestinationResolutionError,
    UnsafeDestinationError,
    safe_display_url,
    validate_destination_url,
)


def _resolve_to(*addresses):
    def fake_getaddrinfo(host, port):
        return [
            (socket.AF_INET6 if ":" in address else socket.AF_INET, 1, 6, "", (address, port, 0, 0))
            if ":" in address
            else (socket.AF_INET, 1, 6, "", (address, port))
            for address in addresses
        ]

    return fake_getaddrinfo


def test_public_https_destination_is_allowed(monkeypatch):
    monkeypatch.setattr(socket, "getaddrinfo", _resolve_to("93.184.216.34"))
    url = "https://example.com/webhook"
    assert validate_destination_url(url) == url


@pytest.mark.parametrize(
    "address",
    [
        "127.0.0.1",
        "10.0.0.7",
        "172.16.0.5",
        "192.168.1.10",
        "169.254.169.254",
        "0.0.0.0",
        "::1",
        "fc00::1",
        "fe80::1",
        "::ffff:127.0.0.1",
    ],
)
def test_private_loopback_and_link_local_are_blocked(address):
    url = f"https://[{address}]/hook" if ":" in address else f"https://{address}/hook"
    with pytest.raises(UnsafeDestinationError):
        validate_destination_url(url)


def test_private_destination_can_be_allowed_for_local_development():
    url = "http://127.0.0.1:9000/hook"
    assert (
        validate_destination_url(url, allow_private=True, require_https=False) == url
    )


def test_https_is_required_in_production_mode():
    with pytest.raises(UnsafeDestinationError):
        validate_destination_url("http://example.com/hook")


def test_url_credentials_are_rejected():
    with pytest.raises(UnsafeDestinationError):
        validate_destination_url("https://user:pass@example.com/hook")


@pytest.mark.parametrize(
    "url",
    ["ftp://example.com/hook", "file:///etc/passwd", "https:///nohost", ""],
)
def test_unsafe_schemes_and_missing_hosts_are_rejected(url):
    with pytest.raises(UnsafeDestinationError):
        validate_destination_url(url)


def test_metadata_hostname_is_rejected():
    with pytest.raises(UnsafeDestinationError):
        validate_destination_url("https://metadata.google.internal/computeMetadata/v1")


def test_mixed_public_and_private_dns_answers_are_rejected(monkeypatch):
    monkeypatch.setattr(
        socket, "getaddrinfo", _resolve_to("93.184.216.34", "127.0.0.1")
    )
    with pytest.raises(UnsafeDestinationError):
        validate_destination_url("https://example.com/hook")


def test_dns_failure_is_retryable(monkeypatch):
    def fail(*args, **kwargs):
        raise socket.gaierror("no such host")

    monkeypatch.setattr(socket, "getaddrinfo", fail)
    with pytest.raises(DestinationResolutionError):
        validate_destination_url("https://does-not-exist.example/hook")


def test_safe_display_url_strips_secrets_and_query():
    display = safe_display_url("https://user:pass@example.com:8443/hook?token=abc")
    assert display == "https://example.com:8443/hook"
    assert "pass" not in display
    assert "token" not in display


def test_safe_display_url_handles_invalid_port():
    assert safe_display_url("https://example.com:not-a-port/hook") == "[invalid URL]"
