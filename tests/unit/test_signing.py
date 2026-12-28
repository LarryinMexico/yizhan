"""Contracts section 8: request format and signature."""

import base64
import hashlib
import hmac
import json
import uuid
from datetime import UTC, datetime, timedelta, timezone

import pytest

from yizhan.delivery.signing import build_request, verify_signature

pytestmark = pytest.mark.unit

SECRET = "whsec_" + base64.b64encode(b"k" * 32).decode()
NOW = datetime(2026, 11, 13, 10, 0, 0, tzinfo=UTC)
MESSAGE_ID = uuid.UUID("11111111-1111-1111-1111-111111111111")
DELIVERY_ID = uuid.UUID("22222222-2222-2222-2222-222222222222")


def signed(**overrides):
    fields = {
        "message_id": MESSAGE_ID,
        "event_type": "invoice.paid",
        "created_at": NOW,
        "payload": {"amount": 1, "note": "驛站"},
        "delivery_id": DELIVERY_ID,
        "attempt_no": 2,
        "secret": SECRET,
        "now": NOW,
    }
    return build_request(**{**fields, **overrides})


def test_signature_matches_independent_hmac():
    request = signed()

    expected = hmac.new(
        b"k" * 32,
        f"{MESSAGE_ID}.{int(NOW.timestamp())}.".encode() + request.body,
        hashlib.sha256,
    ).hexdigest()

    assert request.headers["Yizhan-Signature"] == f"v1={expected}"


def test_headers():
    headers = signed().headers

    assert headers["Content-Type"] == "application/json"
    assert headers["User-Agent"].startswith("Yizhan/")
    assert headers["Yizhan-Message-Id"] == str(MESSAGE_ID)
    assert headers["Yizhan-Delivery-Id"] == str(DELIVERY_ID)
    assert headers["Yizhan-Attempt"] == "2"
    assert headers["Yizhan-Timestamp"] == str(int(NOW.timestamp()))


def test_body_is_compact_utf8():
    body = signed(created_at=NOW.astimezone(timezone(timedelta(hours=8)))).body

    assert (
        body
        == (
            '{"id":"11111111-1111-1111-1111-111111111111","type":"invoice.paid",'
            '"created_at":"2026-11-13T10:00:00Z","data":{"amount":1,"note":"驛站"}}'
        ).encode()
    )
    assert json.loads(body)["data"]["note"] == "驛站"


def test_verify_accepts_own_request():
    request = signed()
    lowercased = {name.lower(): value for name, value in request.headers.items()}

    assert verify_signature(secret=SECRET, headers=request.headers, body=request.body, now=NOW)
    assert verify_signature(secret=SECRET, headers=lowercased, body=request.body, now=NOW)


def test_verify_rejects_tampered_body():
    request = signed()
    tampered = request.body.replace(b'"amount":1', b'"amount":9')

    assert not verify_signature(secret=SECRET, headers=request.headers, body=tampered, now=NOW)


def test_verify_rejects_wrong_secret():
    request = signed()
    other = "whsec_" + base64.b64encode(b"x" * 32).decode()

    assert not verify_signature(secret=other, headers=request.headers, body=request.body, now=NOW)


@pytest.mark.parametrize("skew", [301, -301])
def test_verify_rejects_old_timestamp(skew: int):
    request = signed()
    later = NOW + timedelta(seconds=skew)

    assert not verify_signature(
        secret=SECRET, headers=request.headers, body=request.body, now=later
    )


@pytest.mark.parametrize(
    "change",
    [
        {"Yizhan-Signature": None},
        {"Yizhan-Timestamp": None},
        {"Yizhan-Message-Id": None},
        {"Yizhan-Timestamp": "soon"},
        {"Yizhan-Signature": "v1=é"},
    ],
)
def test_verify_rejects_missing_or_broken_headers(change: dict):
    request = signed()
    headers = {**request.headers, **change}
    headers = {name: value for name, value in headers.items() if value is not None}

    assert not verify_signature(secret=SECRET, headers=headers, body=request.body, now=NOW)
