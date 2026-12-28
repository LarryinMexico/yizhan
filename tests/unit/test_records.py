"""Contracts section 4: what goes on the Kafka topics."""

import json
import uuid
from datetime import UTC, datetime

import pytest

from yizhan.queue.records import DeliveryRecord, MalformedRecord

pytestmark = pytest.mark.unit

ID = "0b9f6f0e-6e0a-4c3e-9d1c-0d9b7a1f2e3d"


def test_record_roundtrip():
    record = DeliveryRecord(
        delivery_id=uuid.UUID(ID), attempt_no=3, enqueued_at=datetime(2026, 11, 13, 10, tzinfo=UTC)
    )

    raw = record.encode()

    assert json.loads(raw) == {
        "delivery_id": ID,
        "attempt_no": 3,
        "enqueued_at": "2026-11-13T10:00:00Z",
    }
    assert DeliveryRecord.decode(raw) == record


@pytest.mark.parametrize(
    "raw",
    [
        b"not json",
        b"\xff\xfe",
        b"null",
        b"[1]",
        json.dumps({"delivery_id": ID, "attempt_no": 1}).encode(),
        json.dumps({"delivery_id": "x", "attempt_no": 1, "enqueued_at": "2026-01-01Z"}).encode(),
        json.dumps(
            {"delivery_id": ID, "attempt_no": 0, "enqueued_at": "2026-01-01T00:00:00Z"}
        ).encode(),
        json.dumps(
            {"delivery_id": ID, "attempt_no": "1", "enqueued_at": "2026-01-01T00:00:00Z"}
        ).encode(),
    ],
)
def test_decode_rejects_garbage(raw: bytes):
    with pytest.raises(MalformedRecord):
        DeliveryRecord.decode(raw)
