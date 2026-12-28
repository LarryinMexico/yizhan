"""Contracts section 2: the database itself enforces what must be true."""

import pytest
from alembic import command
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ..conftest import alembic_config
from ..support.factories import (
    make_application,
    make_attempt,
    make_delivery,
    make_endpoint,
    make_message,
)

pytestmark = pytest.mark.integration


async def test_schema_unique_idempotency_key_per_application(db_session: AsyncSession):
    first = await make_application(db_session)
    second = await make_application(db_session)
    await make_message(db_session, first, idempotency_key="k1")

    # The same key under another application, and repeated NULL keys, are fine.
    await make_message(db_session, second, idempotency_key="k1")
    await make_message(db_session, first, idempotency_key=None)
    await make_message(db_session, first, idempotency_key=None)

    with pytest.raises(IntegrityError):
        await make_message(db_session, first, idempotency_key="k1")


async def test_schema_unique_attempt_number(db_session: AsyncSession):
    application = await make_application(db_session)
    endpoint = await make_endpoint(db_session, application)
    message = await make_message(db_session, application)
    delivery = await make_delivery(db_session, message, endpoint)
    await make_attempt(db_session, delivery, attempt_no=1)

    with pytest.raises(IntegrityError):
        await make_attempt(db_session, delivery, attempt_no=1)


async def test_schema_status_check(db_session: AsyncSession):
    application = await make_application(db_session)
    endpoint = await make_endpoint(db_session, application)
    message = await make_message(db_session, application)

    with pytest.raises(IntegrityError):
        await make_delivery(db_session, message, endpoint, status="bogus")


def test_migration_matches_models(postgres_url: str):
    command.check(alembic_config(postgres_url))  # raises if models and migrations differ


async def test_schema_indexes_match_contract(db_session: AsyncSession):
    """`alembic check` ignores CHECK constraints and most partial-index details."""
    result = await db_session.execute(
        text("SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = 'public'")
    )
    indexes = dict(result.all())
    assert "WHERE (deleted_at IS NULL)" in indexes["endpoints_app"]
    assert indexes["messages_idempotency"].startswith("CREATE UNIQUE INDEX")
    assert "WHERE (idempotency_key IS NOT NULL)" in indexes["messages_idempotency"]
    assert "(application_id, created_at DESC, id DESC)" in indexes["messages_app_created"]
    assert "(application_id, created_at DESC, id DESC)" in indexes["deliveries_app_created"]
    assert "(message_id)" in indexes["deliveries_message"]
    assert "(next_attempt_at)" in indexes["deliveries_due"]
    assert "status = 'pending'" in indexes["deliveries_due"]
    assert "next_attempt_at IS NOT NULL" in indexes["deliveries_due"]

    result = await db_session.execute(
        text("SELECT conname FROM pg_constraint WHERE connamespace = 'public'::regnamespace")
    )
    constraints = set(result.scalars())
    assert {
        "applications_name_check",
        "api_keys_key_hash_key",
        "deliveries_status_check",
        "attempts_attempt_no_check",
        "attempts_delivery_id_attempt_no_key",
    } <= constraints
