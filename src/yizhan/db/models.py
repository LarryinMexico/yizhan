"""ORM models for contracts section 2. The migrations are what create the schema;
`alembic check` (see tests) fails if these models drift from them."""

import uuid
from datetime import datetime

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    MetaData,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

PENDING = "pending"
SUCCEEDED = "succeeded"
FAILED = "failed"


class Base(DeclarativeBase):
    # The same names PostgreSQL would pick by itself, so code can refer to them.
    metadata = MetaData(
        naming_convention={
            "pk": "%(table_name)s_pkey",
            "fk": "%(table_name)s_%(column_0_name)s_fkey",
            "uq": "%(table_name)s_%(column_0_N_name)s_key",
            "ck": "%(table_name)s_%(constraint_name)s_check",
        }
    )
    type_annotation_map = {str: Text, datetime: DateTime(timezone=True)}


def _id() -> Mapped[uuid.UUID]:
    return mapped_column(primary_key=True, default=uuid.uuid4)


def _created_at() -> Mapped[datetime]:
    return mapped_column(server_default=func.now())


def _application_fk() -> Mapped[uuid.UUID]:
    return mapped_column(ForeignKey("applications.id", ondelete="CASCADE"))


class Application(Base):
    __tablename__ = "applications"
    __table_args__ = (CheckConstraint("char_length(name) BETWEEN 1 AND 100", name="name"),)

    id: Mapped[uuid.UUID] = _id()
    name: Mapped[str]
    endpoint_limit: Mapped[int] = mapped_column(server_default=text("10"))
    daily_message_limit: Mapped[int] = mapped_column(server_default=text("10000"))
    created_at: Mapped[datetime] = _created_at()


class ApiKey(Base):
    __tablename__ = "api_keys"
    __table_args__ = (UniqueConstraint("key_hash"),)

    id: Mapped[uuid.UUID] = _id()
    application_id: Mapped[uuid.UUID] = _application_fk()
    key_hash: Mapped[str]
    prefix: Mapped[str]
    created_at: Mapped[datetime] = _created_at()
    revoked_at: Mapped[datetime | None]


class Endpoint(Base):
    __tablename__ = "endpoints"
    __table_args__ = (
        Index("endpoints_app", "application_id", postgresql_where=text("deleted_at IS NULL")),
    )

    id: Mapped[uuid.UUID] = _id()
    application_id: Mapped[uuid.UUID] = _application_fk()
    url: Mapped[str]
    description: Mapped[str] = mapped_column(default="", server_default=text("''"))
    secret: Mapped[str]
    event_types: Mapped[list[str]] = mapped_column(
        ARRAY(Text), default=list, server_default=text("'{}'")
    )
    disabled: Mapped[bool] = mapped_column(default=False, server_default=text("false"))
    created_at: Mapped[datetime] = _created_at()
    deleted_at: Mapped[datetime | None]


class Message(Base):
    __tablename__ = "messages"
    __table_args__ = (
        Index(
            "messages_idempotency",
            "application_id",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
        Index("messages_app_created", "application_id", text("created_at DESC"), text("id DESC")),
    )

    id: Mapped[uuid.UUID] = _id()
    application_id: Mapped[uuid.UUID] = _application_fk()
    event_type: Mapped[str]
    payload: Mapped[dict] = mapped_column(JSONB)
    idempotency_key: Mapped[str | None]
    created_at: Mapped[datetime] = _created_at()


class Delivery(Base):
    __tablename__ = "deliveries"
    __table_args__ = (
        CheckConstraint("status IN ('pending', 'succeeded', 'failed')", name="status"),
        Index("deliveries_app_created", "application_id", text("created_at DESC"), text("id DESC")),
        Index("deliveries_message", "message_id"),
        Index(
            "deliveries_due",
            "next_attempt_at",
            postgresql_where=text("status = 'pending' AND next_attempt_at IS NOT NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = _id()
    message_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("messages.id", ondelete="CASCADE"))
    endpoint_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("endpoints.id"))
    application_id: Mapped[uuid.UUID] = _application_fk()
    status: Mapped[str] = mapped_column(default=PENDING, server_default=text("'pending'"))
    attempt_count: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    next_attempt_at: Mapped[datetime | None]
    replay_of: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("deliveries.id"))
    created_at: Mapped[datetime] = _created_at()
    updated_at: Mapped[datetime] = _created_at()

    # lazy="raise": async code cannot load on attribute access, so queries must ask for these.
    message: Mapped[Message] = relationship(lazy="raise")
    endpoint: Mapped[Endpoint] = relationship(lazy="raise")


class Attempt(Base):
    __tablename__ = "attempts"
    __table_args__ = (
        UniqueConstraint("delivery_id", "attempt_no"),
        CheckConstraint("attempt_no >= 1", name="attempt_no"),
    )

    id: Mapped[uuid.UUID] = _id()
    delivery_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("deliveries.id", ondelete="CASCADE"))
    attempt_no: Mapped[int]
    status_code: Mapped[int | None]
    latency_ms: Mapped[int]
    error: Mapped[str | None]
    response_body: Mapped[str | None]
    created_at: Mapped[datetime] = _created_at()
