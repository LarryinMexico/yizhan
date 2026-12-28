"""Endpoint URL rules applied at creation and update time (contracts section 7).

This is an early, friendly rejection, not the security boundary. A host name can resolve
to a private address at any later moment, so every delivery attempt checks the address
it actually connects to (see safehttp.py).
"""

import ipaddress
from urllib.parse import urlsplit

MAX_URL_LENGTH = 2048


class InvalidEndpointUrl(ValueError):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _is_ip_literal(host: str) -> bool:
    try:
        ipaddress.ip_address(host)
        return True
    except ValueError:
        pass
    # Resolvers also accept forms such as 2130706433, 127.1 and 0x7f000001.
    # No real top-level domain is numeric.
    last = host.rstrip(".").rsplit(".", 1)[-1]
    return last.isdigit() or last.startswith("0x")


def validate_endpoint_url(url: str, *, allow_insecure: bool) -> None:
    if len(url) > MAX_URL_LENGTH:
        raise InvalidEndpointUrl(f"URL is longer than {MAX_URL_LENGTH} characters")
    if any(char.isspace() or not char.isprintable() for char in url):
        raise InvalidEndpointUrl("URL contains spaces or control characters")
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError as exc:
        raise InvalidEndpointUrl("URL cannot be parsed") from exc

    if parts.scheme not in ("http", "https"):
        raise InvalidEndpointUrl("URL must use https")
    host = parts.hostname
    if not host:
        raise InvalidEndpointUrl("URL has no host")

    if allow_insecure:  # local development and tests only
        return
    if parts.scheme != "https":
        raise InvalidEndpointUrl("URL must use https")
    if port not in (None, 443):
        raise InvalidEndpointUrl("URL must use port 443")
    if parts.username is not None or parts.password is not None:
        raise InvalidEndpointUrl("URL must not contain a user name or password")
    if _is_ip_literal(host):
        raise InvalidEndpointUrl("URL must use a host name, not an IP address")
