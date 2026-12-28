"""Create rows directly in the database, so a test can set up any state it needs."""

import uuid
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.api.auth import generate_api_key
from yizhan.db.models import ApiKey, Application, Attempt, Delivery, Endpoint, Message


async def _save(session: AsyncSession, row: Any) -> Any:
    session.add(row)
    await session.commit()
    return row


async def make_application(session: AsyncSession, **fields: Any) -> Application:
    return await _save(session, Application(**{"name": "test app", **fields}))


async def make_api_key(session: AsyncSession, application: Application, **fields: Any) -> str:
    """Store a key for the application and return the clear-text value a client would send."""
    key, key_hash, prefix = generate_api_key()
    await _save(
        session,
        ApiKey(application_id=application.id, key_hash=key_hash, prefix=prefix, **fields),
    )
    return key


async def make_tenant(session: AsyncSession, **fields: Any) -> tuple[Application, dict[str, str]]:
    """An application together with the headers that authenticate as it."""
    application = await make_application(session, **fields)
    key = await make_api_key(session, application)
    return application, {"Authorization": f"Bearer {key}"}


async def make_endpoint(session: AsyncSession, application: Application, **fields: Any) -> Endpoint:
    values = {
        "url": "https://example.com/hook",
        "secret": "whsec_MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
        **fields,
    }
    return await _save(session, Endpoint(application_id=application.id, **values))


async def make_message(session: AsyncSession, application: Application, **fields: Any) -> Message:
    values = {"event_type": "invoice.paid", "payload": {"amount": 1}, **fields}
    return await _save(session, Message(application_id=application.id, **values))


async def make_delivery(
    session: AsyncSession, message: Message, endpoint: Endpoint, **fields: Any
) -> Delivery:
    return await _save(
        session,
        Delivery(
            message_id=message.id,
            endpoint_id=endpoint.id,
            application_id=message.application_id,
            **fields,
        ),
    )


async def make_attempt(session: AsyncSession, delivery: Delivery, **fields: Any) -> Attempt:
    values = {"id": uuid.uuid4(), "attempt_no": 1, "latency_ms": 5, "status_code": 200, **fields}
    return await _save(session, Attempt(delivery_id=delivery.id, **values))
