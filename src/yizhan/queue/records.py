"""Record formats on the Kafka topics (contracts section 4).

A delivery record carries only an ID and the attempt number. PostgreSQL is the source
of truth, which keeps records small and makes a duplicate or stale record harmless.
"""

import uuid
from datetime import datetime
from typing import Literal, Self

from pydantic import BaseModel, Field, ValidationError


class MalformedRecord(ValueError):
    pass


class DeliveryRecord(BaseModel):
    delivery_id: uuid.UUID
    attempt_no: int = Field(ge=1, strict=True)
    enqueued_at: datetime

    def encode(self) -> bytes:
        return self.model_dump_json().encode()

    @classmethod
    def decode(cls, raw: bytes) -> Self:
        try:
            return cls.model_validate_json(raw)
        except ValidationError as exc:
            raise MalformedRecord(str(exc)) from exc


class DlqRecord(BaseModel):
    # The IDs are unknown when the original record could not be read.
    delivery_id: uuid.UUID | None = None
    message_id: uuid.UUID | None = None
    endpoint_id: uuid.UUID | None = None
    reason: Literal["attempts_exhausted", "malformed_record"]
    detail: str
    at: datetime

    def encode(self) -> bytes:
        return self.model_dump_json().encode()
