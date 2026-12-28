"""The HTTP client against a real local server (contracts sections 6 and 7)."""

import asyncio
import ssl
import subprocess
from collections.abc import AsyncIterator
from pathlib import Path

import httpcore
import pytest

from yizhan.delivery.safehttp import HttpOutcome, SafeHttpClient

from ..conftest import RunningReceiver, free_port

pytestmark = pytest.mark.integration

PUBLIC = "1.1.1.1"


class Resolver:
    """Answers from a script instead of DNS. Repeats the last answer."""

    def __init__(self, *answers: list[str]) -> None:
        self.answers = list(answers)
        self.calls = 0

    async def __call__(self, host: str, port: int) -> list[str]:
        self.calls += 1
        return self.answers[min(self.calls, len(self.answers)) - 1]


class LoopbackOnly(httpcore.AnyIOBackend):
    """Records every address the client tries to connect to, and keeps the test offline."""

    def __init__(self) -> None:
        self.connected: list[str] = []

    async def connect_tcp(self, host: str, port: int, **options):
        self.connected.append(host)
        if host != "127.0.0.1":
            raise httpcore.ConnectError("no network in tests")
        return await super().connect_tcp(host, port, **options)


async def post(url: str, **options) -> HttpOutcome:
    options = {"timeout_seconds": 2, "allow_insecure": True, **options}
    client = SafeHttpClient(**options)
    try:
        return await client.post(url, headers={"Content-Type": "application/json"}, body=b"{}")
    finally:
        await client.aclose()


async def test_outcome_200(receiver: RunningReceiver):
    outcome = await post(receiver.url("a"))

    assert (outcome.status_code, outcome.error, outcome.response_body) == (200, None, "ok")
    assert outcome.ok
    assert outcome.latency_ms >= 0
    [request] = receiver.received("a")
    assert request["body"] == "{}"
    assert request["headers"]["content-type"] == "application/json"
    assert request["headers"]["host"] == receiver.base_url.removeprefix("http://")


async def test_outcome_500(receiver: RunningReceiver):
    receiver.control("a", "status", status=500, body="broken")

    outcome = await post(receiver.url("a"))

    assert (outcome.status_code, outcome.error, outcome.response_body) == (500, None, "broken")
    assert not outcome.ok


async def test_outcome_timeout(receiver: RunningReceiver):
    receiver.control("a", "timeout")

    outcome = await post(receiver.url("a"), timeout_seconds=0.5)

    assert (outcome.status_code, outcome.error) == (None, "timeout")
    assert 450 <= outcome.latency_ms < 1500


async def test_outcome_connect_error():
    outcome = await post(f"http://127.0.0.1:{free_port()}/")

    assert (outcome.status_code, outcome.error) == (None, "connect_error")


async def test_unresolvable_host_is_connect_error():
    async def failing(host: str, port: int) -> list[str]:
        raise OSError("name not known")

    outcome = await post("https://nowhere.test/", resolver=failing, allow_insecure=False)

    assert outcome.error == "connect_error"


async def test_dropped_connection_is_request_error(receiver: RunningReceiver):
    receiver.control("a", "close")

    outcome = await post(receiver.url("a"))

    assert (outcome.status_code, outcome.error) == (None, "request_error")


async def test_redirect_is_not_followed(receiver: RunningReceiver):
    receiver.control("a", "status", status=302)

    outcome = await post(receiver.url("a"))

    assert (outcome.status_code, outcome.ok) == (302, False)
    assert receiver.received("a-redirected") == []


async def test_response_body_truncated(receiver: RunningReceiver):
    receiver.control("a", "ok", body="驛" * 5000)

    outcome = await post(receiver.url("a"))

    assert outcome.response_body == "驛" * 1024


async def test_response_body_is_safe_to_store(receiver: RunningReceiver):
    receiver.control("a", "ok", body="a\x00b")  # PostgreSQL cannot store NUL

    outcome = await post(receiver.url("a"))

    assert outcome.response_body == "ab"


async def test_every_attempt_uses_a_new_connection(receiver: RunningReceiver):
    backend = LoopbackOnly()
    client = SafeHttpClient(timeout_seconds=2, allow_insecure=True, backend=backend)
    for _ in range(3):
        await client.post(receiver.url("a"), headers={}, body=b"{}")
    await client.aclose()

    assert len(backend.connected) == 3  # so the address is checked every time


async def test_blocks_private_address(receiver: RunningReceiver):
    outcome = await post(receiver.url("a"), allow_insecure=False)

    assert (outcome.status_code, outcome.error) == (None, "blocked_address")
    assert receiver.received("a") == []


async def test_blocks_when_any_resolved_address_is_private():
    backend = LoopbackOnly()

    outcome = await post(
        "http://mixed.test/",
        allow_insecure=False,
        resolver=Resolver([PUBLIC, "10.0.0.1"]),
        backend=backend,
    )

    assert outcome.error == "blocked_address"
    assert backend.connected == []


async def test_dns_rebinding_cannot_bypass(receiver: RunningReceiver):
    """A public answer for the check and a private one for the connection must not work:
    the client resolves once and connects to the address it checked."""
    resolver = Resolver([PUBLIC], ["127.0.0.1"])
    backend = LoopbackOnly()
    port = receiver.base_url.rsplit(":", 1)[1]

    outcome = await post(
        f"http://rebind.test:{port}/hook/a",
        allow_insecure=False,
        resolver=resolver,
        backend=backend,
    )

    assert outcome.error == "connect_error"  # the public address is unreachable here
    assert resolver.calls == 1
    assert backend.connected == [PUBLIC]
    assert receiver.received("a") == []


@pytest.fixture
async def tls_server(tmp_path: Path) -> AsyncIterator[tuple[int, Path, list[str]]]:
    """A TLS server with a self-signed certificate for hook.test. Records the SNI names."""
    certificate, key = tmp_path / "cert.pem", tmp_path / "key.pem"
    await asyncio.to_thread(
        subprocess.run,
        [
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
            "-subj", "/CN=hook.test", "-addext", "subjectAltName=DNS:hook.test",
            "-keyout", str(key), "-out", str(certificate),
        ],
        check=True,
        capture_output=True,
    )  # fmt: skip
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certificate, key)
    names: list[str] = []
    context.sni_callback = lambda sock, name, ctx: names.append(name)

    async def respond(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readuntil(b"\r\n\r\n")
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
        await writer.drain()
        writer.close()

    port = free_port()
    server = await asyncio.start_server(respond, "127.0.0.1", port, ssl=context)
    yield port, certificate, names
    server.close()


async def test_untrusted_certificate_is_tls_error(tls_server):
    port, _, _ = tls_server

    outcome = await post(f"https://127.0.0.1:{port}/")

    assert (outcome.status_code, outcome.error) == (None, "tls_error")


async def test_tls_still_checks_the_host_name_after_pinning(tls_server):
    """We connect to an IP address, but SNI and verification must use the URL's host."""
    port, certificate, names = tls_server
    trusting = ssl.create_default_context(cafile=str(certificate))
    resolver = Resolver(["127.0.0.1"])

    good = await post(f"https://hook.test:{port}/", resolver=resolver, ssl_context=trusting)
    bad = await post(f"https://other.test:{port}/", resolver=resolver, ssl_context=trusting)

    assert (good.status_code, good.error) == (200, None)
    assert bad.error == "tls_error"
    assert names == ["hook.test", "other.test"]
