"""Request and response bodies."""

import uuid
from typing import Annotated

from pydantic import AfterValidator, BaseModel, Field


def _no_nul(value: str) -> str:
    if "\x00" in value:  # PostgreSQL text cannot store it
        raise ValueError("must not contain the NUL character")
    return value


SafeStr = Annotated[str, AfterValidator(_no_nul)]


class ApplicationCreate(BaseModel):
    name: Annotated[SafeStr, Field(min_length=1, max_length=100)]


class ApplicationCreated(BaseModel):
    id: uuid.UUID
    name: str
    api_key: str
