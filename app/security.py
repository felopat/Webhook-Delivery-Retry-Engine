import ipaddress
import socket
from collections.abc import Callable, Sequence
from urllib.parse import urlsplit

Resolver = Callable[[str], Sequence[str]]

ALLOWED_SCHEMES = {"http", "https"}
BLOCKED_HOSTNAMES = {"localhost", "metadata.google.internal"}


class SSRFBlockedError(ValueError):
    """Raised when an outbound webhook URL targets a disallowed host or IP."""


def default_resolver(hostname: str) -> list[str]:
    infos = socket.getaddrinfo(hostname, None, type=socket.SOCK_STREAM)
    return [str(info[4][0]) for info in infos]


def get_url_resolver() -> Resolver:
    return default_resolver


def _check_ip_is_public(raw_ip: str, hostname: str) -> None:
    try:
        ip = ipaddress.ip_address(raw_ip)
    except ValueError as exc:
        raise SSRFBlockedError(f"Invalid resolved IP '{raw_ip}' for host '{hostname}'") from exc

    if not ip.is_global:
        raise SSRFBlockedError(
            f"Blocked non-public IP '{ip}' for host '{hostname}'"
        )


def validate_outbound_url(url: str, resolver: Resolver | None = None) -> None:
    parsed = urlsplit(url)
    if parsed.scheme.lower() not in ALLOWED_SCHEMES:
        raise SSRFBlockedError(
            f"Disallowed URL scheme '{parsed.scheme}'; only http and https are allowed"
        )

    if not parsed.hostname:
        raise SSRFBlockedError("URL must include a non-empty hostname")

    host = parsed.hostname.rstrip(".").lower()
    if host in BLOCKED_HOSTNAMES or host.endswith(".localhost"):
        raise SSRFBlockedError(f"Blocked local/internal hostname '{host}'")

    # If the host is already a literal IP address, validate it directly without DNS.
    try:
        ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        _check_ip_is_public(host, host)
        return

    resolve_fn = resolver or default_resolver
    try:
        resolved_ips = list(resolve_fn(host))
    except socket.gaierror as exc:
        raise SSRFBlockedError(f"Could not resolve hostname '{host}': {exc}") from exc

    if not resolved_ips:
        raise SSRFBlockedError(f"Hostname '{host}' did not resolve to any IP address")

    for raw_ip in resolved_ips:
        _check_ip_is_public(raw_ip, host)
