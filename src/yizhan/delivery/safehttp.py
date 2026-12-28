"""Send a webhook without letting a user's URL reach our own network (SSRF).

Checking a host name and then letting the HTTP library resolve it again is not enough:
the second DNS answer can differ from the first ("DNS rebinding"). So the check lives in
the network layer, at the one place that opens connections: resolve once, vet every
address, and connect to a vetted address. TLS still verifies the original host name.
"""

import asyncio
import ipaddress
import socket
import ssl
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import httpcore
import httpx

Resolver = Callable[[str, int], Awaitable[list[str]]]

MAX_RESPONSE_CHARS = 1024
_MAX_RESPONSE_BYTES = MAX_RESPONSE_CHARS * 4  # a character is at most 4 bytes of UTF-8


class BlockedAddress(Exception):
    pass


class TlsFailed(Exception):
    pass


def is_allowed_address(address: str) -> bool:
    """True only for ordinary public unicast addresses."""
    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        return False
    # is_global alone lets multicast, site-local and NAT64 addresses through.
    return (
        ip.is_global
        and not ip.is_multicast
        and not ip.is_reserved
        and not getattr(ip, "is_site_local", False)
    )


async def system_resolver(host: str, port: int) -> list[str]:
    infos = await asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return list(dict.fromkeys(info[4][0] for info in infos))


# The `timeout` parameters below are httpcore's interface, hence the noqa: ASYNC109.
class _Stream(httpcore.AsyncNetworkStream):
    """Passes everything through, and labels a TLS handshake failure as such."""

    def __init__(self, inner: httpcore.AsyncNetworkStream) -> None:
        self._inner = inner

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:  # noqa: ASYNC109
        return await self._inner.read(max_bytes, timeout)

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:  # noqa: ASYNC109
        await self._inner.write(buffer, timeout)

    async def aclose(self) -> None:
        await self._inner.aclose()

    async def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,  # noqa: ASYNC109
    ) -> httpcore.AsyncNetworkStream:
        try:
            return await self._inner.start_tls(ssl_context, server_hostname, timeout)
        except httpcore.TimeoutException:
            raise
        except Exception as exc:
            raise TlsFailed(str(exc)) from exc

    def get_extra_info(self, info: str) -> object:
        return self._inner.get_extra_info(info)


class _PinnedBackend(httpcore.AsyncNetworkBackend):
    def __init__(
        self, inner: httpcore.AsyncNetworkBackend, resolver: Resolver, allow_insecure: bool
    ) -> None:
        self._inner = inner
        self._resolver = resolver
        self._allow_insecure = allow_insecure

    async def connect_tcp(
        self,
        host,
        port,
        timeout=None,  # noqa: ASYNC109
        local_address=None,
        socket_options=None,
    ):
        try:
            addresses = await self._resolver(host, port)
        except (OSError, UnicodeError) as exc:
            raise httpcore.ConnectError(f"cannot resolve {host}") from exc
        if not self._allow_insecure and not all(map(is_allowed_address, addresses)):
            raise BlockedAddress(host)

        failure = httpcore.ConnectError(f"no addresses for {host}")
        for address in addresses:  # every one of these has been vetted
            try:
                stream = await self._inner.connect_tcp(
                    address,
                    port,
                    timeout=timeout,
                    local_address=local_address,
                    socket_options=socket_options,
                )
                return _Stream(stream)
            except httpcore.ConnectError as exc:
                failure = exc
        raise failure

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


@dataclass(frozen=True)
class HttpOutcome:
    status_code: int | None
    latency_ms: int
    error: str | None  # one of the values in contracts section 6
    response_body: str | None  # truncated to 1024 characters

    @property
    def ok(self) -> bool:
        return self.status_code is not None and 200 <= self.status_code <= 299


class SafeHttpClient:
    def __init__(
        self,
        *,
        timeout_seconds: float,
        allow_insecure: bool,
        resolver: Resolver | None = None,
        backend: httpcore.AsyncNetworkBackend | None = None,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        self._timeout = timeout_seconds
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=ssl_context,  # None: verify against the certifi CA bundle
            max_connections=100,
            # No reuse, so every attempt resolves and checks the address again.
            max_keepalive_connections=0,
            network_backend=_PinnedBackend(
                backend or httpcore.AnyIOBackend(), resolver or system_resolver, allow_insecure
            ),
        )

    async def post(self, url: str, *, headers: dict[str, str], body: bytes) -> HttpOutcome:
        """One request. Redirects are not followed, and no network or HTTP failure is
        raised: the outcome describes it."""
        started = time.monotonic()
        status: int | None = None
        text: str | None = None
        error: str | None = None
        try:
            async with asyncio.timeout(self._timeout):  # the whole attempt, DNS included
                status, text = await self._send(url, headers, body)
        except (TimeoutError, httpcore.TimeoutException):
            error = "timeout"
        except BlockedAddress:
            error = "blocked_address"
        except TlsFailed:
            error = "tls_error"
        except httpcore.ConnectError:
            error = "connect_error"
        except Exception:
            error = "request_error"
        latency_ms = round((time.monotonic() - started) * 1000)
        return HttpOutcome(status, latency_ms, error, text)

    async def _send(self, url: str, headers: dict[str, str], body: bytes) -> tuple[int, str]:
        parsed = httpx.URL(url)  # handles international host names
        target = httpcore.URL(
            scheme=parsed.raw_scheme,
            host=parsed.raw_host,
            port=parsed.port,
            target=parsed.raw_path,
        )
        request_headers = [(b"Host", parsed.netloc), (b"Content-Length", str(len(body)).encode())]
        request_headers += [(k.encode("ascii"), v.encode("ascii")) for k, v in headers.items()]

        async with self._pool.stream(
            "POST", target, headers=request_headers, content=body
        ) as response:
            received = bytearray()
            async for chunk in response.aiter_stream():  # never read more than we keep
                received += chunk
                if len(received) >= _MAX_RESPONSE_BYTES:
                    break
            text = received.decode("utf-8", errors="replace").replace("\x00", "")
            return response.status, text[:MAX_RESPONSE_CHARS]

    async def aclose(self) -> None:
        await self._pool.aclose()
