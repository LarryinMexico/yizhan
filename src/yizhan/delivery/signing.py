"""The request we send and its signature (contracts section 8).

The receiver shares the endpoint's secret. Recomputing the HMAC proves the request came
from us and was not changed; the signed timestamp limits how long a captured request
can be replayed.
"""

import base64
import hashlib
import hmac
import json
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

from yizhan import __version__


@dataclass(frozen=True)
class SignedRequest:
    headers: dict[str, str]
    body: bytes


def _signature(secret: str, message_id: str, timestamp: str, body: bytes) -> str:
    key = base64.b64decode(secret.removeprefix("whsec_"))
    signed = f"{message_id}.{timestamp}.".encode() + body
    return "v1=" + hmac.new(key, signed, hashlib.sha256).hexdigest()


def build_request(
    *,
    message_id: uuid.UUID,
    event_type: str,
    created_at: datetime,
    payload: dict,
    delivery_id: uuid.UUID,
    attempt_no: int,
    secret: str,
    now: datetime,
) -> SignedRequest:
    # These exact bytes are both signed and sent.
    body = json.dumps(
        {
            "id": str(message_id),
            "type": event_type,
            "created_at": created_at.astimezone(UTC).isoformat().replace("+00:00", "Z"),
            "data": payload,
        },
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    timestamp = str(int(now.timestamp()))
    return SignedRequest(
        headers={
            "Content-Type": "application/json",
            "User-Agent": f"Yizhan/{__version__}",
            "Yizhan-Message-Id": str(message_id),
            "Yizhan-Delivery-Id": str(delivery_id),
            "Yizhan-Attempt": str(attempt_no),
            "Yizhan-Timestamp": timestamp,
            "Yizhan-Signature": _signature(secret, str(message_id), timestamp, body),
        },
        body=body,
    )


def verify_signature(
    *,
    secret: str,
    headers: Mapping[str, str],
    body: bytes,
    now: datetime,
    tolerance_seconds: int = 300,
) -> bool:
    """What a receiver does. Header names are matched without regard to case."""
    found = {name.lower(): value for name, value in headers.items()}
    try:
        message_id = found["yizhan-message-id"]
        timestamp = found["yizhan-timestamp"]
        signature = found["yizhan-signature"]
        age = abs(now.timestamp() - int(timestamp))
    except (KeyError, ValueError):
        return False
    if age > tolerance_seconds:
        return False
    expected = _signature(secret, message_id, timestamp, body)
    # Constant-time: a normal == would reveal, by timing, how many characters matched.
    return hmac.compare_digest(expected.encode(), signature.encode())
