"""Request and response bodies."""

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


def _no_nul(value: str) -> str:
    if "\x00" in value:  # PostgreSQL text cannot store it
        raise ValueError("must not contain the NUL character")
    return value


SafeStr = Annotated[str, AfterValidator(_no_nul)]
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
