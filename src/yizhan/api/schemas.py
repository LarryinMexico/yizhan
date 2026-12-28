"""Request and response bodies."""

import math
import uuid
from datetime import datetime
from typing import Annotated, Any

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    model_validator,
)


def _storable_text(value: str) -> str:
    """PostgreSQL cannot store a NUL character or an unpaired surrogate."""
    if "\x00" in value:
        raise ValueError("must not contain the NUL character")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("must be valid Unicode") from None
    return value


def _storable_json(value: dict[str, Any]) -> dict[str, Any]:
    """Apply the same rule to every key and value, and refuse NaN and Infinity, which
    Python's parser accepts but JSON does not allow. A loop, not recursion, so deeply
    nested input cannot overflow the stack."""
    pending: list[Any] = [value]
    while pending:
        item = pending.pop()
        if isinstance(item, str):
            _storable_text(item)
        elif isinstance(item, float) and not math.isfinite(item):
            raise ValueError("must not contain NaN or Infinity")
        elif isinstance(item, dict):
            pending.extend(item.keys())
            pending.extend(item.values())
        elif isinstance(item, list):
            pending.extend(item)
    return value


SafeStr = Annotated[str, AfterValidator(_storable_text)]
EventType = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_.\-]{1,128}$")]


class ApplicationCreate(BaseModel):
    name: Annotated[SafeStr, Field(min_length=1, max_length=100)]


class ApplicationCreated(BaseModel):
    id: uuid.UUID
    name: str
    api_key: str


class EndpointCreate(BaseModel):
    url: str
    description: SafeStr = ""
    event_types: list[EventType] = []


class EndpointPatch(BaseModel):
    url: str | None = None
    description: SafeStr | None = None
    event_types: list[EventType] | None = None
    disabled: bool | None = None

    @model_validator(mode="before")
    @classmethod
    def _no_explicit_null(cls, data: Any) -> Any:
        """A field may be left out, but cannot be set to null."""
        if isinstance(data, dict) and any(value is None for value in data.values()):
            raise ValueError("fields cannot be null")
        return data


class EndpointOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    url: str
    description: str
    event_types: list[str]
    disabled: bool
    created_at: datetime


class EndpointCreated(EndpointOut):
    secret: str


class EndpointList(BaseModel):
    data: list[EndpointOut]


class MessageCreate(BaseModel):
    event_type: EventType
    payload: Annotated[dict[str, Any], AfterValidator(_storable_json)]


class DeliveryRef(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    endpoint_id: uuid.UUID
    status: str


class MessageAccepted(BaseModel):
    id: uuid.UUID
    event_type: str
    created_at: datetime
    deliveries: list[DeliveryRef]


class MessageOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    event_type: str
    payload: dict[str, Any]
    created_at: datetime


class MessageDetail(MessageOut):
    deliveries: list[DeliveryRef]


class MessagePage(BaseModel):
    data: list[MessageOut]
    next_before: uuid.UUID | None


class AttemptOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    attempt_no: int
    status_code: int | None
    latency_ms: int
    error: str | None
    response_body: str | None
    created_at: datetime


class DeliveryOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    message_id: uuid.UUID
    endpoint_id: uuid.UUID
    status: str
    attempt_count: int
    next_attempt_at: datetime | None
    replay_of: uuid.UUID | None
    created_at: datetime
    updated_at: datetime


class DeliveryDetail(DeliveryOut):
    attempts: list[AttemptOut]


class DeliveryPage(BaseModel):
    data: list[DeliveryOut]
    next_before: uuid.UUID | None
