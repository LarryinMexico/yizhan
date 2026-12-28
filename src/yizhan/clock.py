"""The current time, in one place. Code that needs deterministic tests takes `now` as a
parameter and defaults to this."""

from datetime import UTC, datetime


def utcnow() -> datetime:
    return datetime.now(UTC)
