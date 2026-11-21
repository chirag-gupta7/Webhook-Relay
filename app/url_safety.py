import ipaddress
import socket
from urllib.parse import urlsplit


class UnsafeDestinationError(ValueError):
    """The destination URL violates the delivery policy (non-retryable)."""


class DestinationResolutionError(ValueError):
    """The destination hostname could not be resolved (retryable)."""


_METADATA_HOSTNAMES = {
    "metadata",
    "metadata.google.internal",
    "instance-data",
    "instance-data.ec2.internal",
}


def _is_disallowed_ip(address: str) -> bool:
    ip = ipaddress.ip_address(address)
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_reserved
        or ip.is_multicast
        or ip.is_unspecified
    )


def validate_destination_url(
    url: str,
    *,
    allow_private: bool = False,
    require_https: bool = True,
) -> str:
    """Validate a destination URL and resolve it to catch DNS-based SSRF.

    Redirects are never followed by the delivery client, so only the initial
    URL needs validation. DNS is resolved again by the HTTP client, leaving a
    small TOCTOU window that is documented in the README.
    """
    if not url or len(url) > 2048:
        raise UnsafeDestinationError("destination URL is missing or too long")

    parsed = urlsplit(url)
    if parsed.scheme not in {"http", "https"}:
        raise UnsafeDestinationError("destination URL must use http or https")
    if require_https and parsed.scheme != "https":
        raise UnsafeDestinationError("destination URL must use https in production")
    if parsed.username or parsed.password:
        raise UnsafeDestinationError("destination URL must not contain credentials")
    if not parsed.hostname:
        raise UnsafeDestinationError("destination URL has no hostname")
    if parsed.hostname.lower() in _METADATA_HOSTNAMES:
        raise UnsafeDestinationError("metadata hostnames are not allowed")

    try:
        addresses = {
            info[4][0]
            for info in socket.getaddrinfo(
                parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80)
            )
        }
    except (socket.gaierror, UnicodeError, OSError) as exc:
        raise DestinationResolutionError("destination hostname could not be resolved") from exc

    if not allow_private:
        if not addresses:
            raise DestinationResolutionError("destination hostname resolved to no addresses")
        for address in addresses:
            try:
                blocked = _is_disallowed_ip(address)
            except ValueError as exc:
                raise UnsafeDestinationError("destination resolved to an invalid IP") from exc
            if blocked:
                raise UnsafeDestinationError(
                    "destination resolves to a private, loopback, or link-local address"
                )

    return url


def safe_display_url(url: str) -> str:
    """Remove userinfo, query string, and fragment before showing or logging."""
    try:
        parsed = urlsplit(url)
    except ValueError:
        return "[invalid URL]"
    host = parsed.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    try:
        port = f":{parsed.port}" if parsed.port else ""
    except ValueError:
        return "[invalid URL]"
    path = parsed.path or "/"
    return f"{parsed.scheme}://{host}{port}{path}"
