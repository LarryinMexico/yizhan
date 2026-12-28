"""The receiver in docs/receiving-webhooks.md must work against what we really send."""

import base64
import re
import threading
import uuid
from datetime import UTC, datetime
from http.server import ThreadingHTTPServer
from pathlib import Path

import httpx
import pytest

from yizhan.delivery.signing import build_request

pytestmark = pytest.mark.unit

DOCUMENT = Path(__file__).resolve().parents[2] / "docs" / "receiving-webhooks.md"
SECRET = "whsec_" + base64.b64encode(b"s" * 32).decode()


@pytest.fixture
def example(monkeypatch: pytest.MonkeyPatch) -> dict:
    monkeypatch.setenv("YIZHAN_SECRET", SECRET)
    [code] = re.findall(r"```python\n(.*?)```", DOCUMENT.read_text(), re.DOTALL)
    namespace = {"__name__": "documented_receiver"}
    exec(compile(code, str(DOCUMENT), "exec"), namespace)
    return namespace


def test_documented_receiver(example: dict, capsys: pytest.CaptureFixture):
    example["Handler"].log_message = lambda *args: None
    server = ThreadingHTTPServer(("127.0.0.1", 0), example["Handler"])
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_port}/"
    request = build_request(
        message_id=uuid.uuid4(),
        event_type="invoice.paid",
        created_at=datetime.now(UTC),
        payload={"note": "驛站"},
        delivery_id=uuid.uuid4(),
        attempt_no=1,
        secret=SECRET,
        now=datetime.now(UTC),
    )
    try:
        with httpx.Client(trust_env=False) as client:
            first = client.post(url, content=request.body, headers=request.headers)
            repeat = client.post(url, content=request.body, headers=request.headers)
            forged = client.post(url, content=request.body + b" ", headers=request.headers)
    finally:
        server.shutdown()
        server.server_close()

    assert (first.status_code, repeat.status_code, forged.status_code) == (204, 204, 401)
    assert capsys.readouterr().out.count("new message:") == 1
