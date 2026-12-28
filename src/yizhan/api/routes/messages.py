import uuid
from typing import Annotated

from fastapi import APIRouter, Header, Query, Response
from sqlalchemy import any_, func, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.api.auth import CurrentApplication, Session
from yizhan.api.errors import not_found
from yizhan.api.pagination import paginate
from yizhan.api.schemas import (
    DeliveryRef,
    MessageAccepted,
    MessageCreate,
    MessageDetail,
    MessageOut,
    MessagePage,
)
from yizhan.db.models import Delivery, Endpoint, Message

router = APIRouter(prefix="/v1/messages", tags=["messages"])


async def _delivery_refs(session: AsyncSession, message_id: uuid.UUID) -> list[DeliveryRef]:
    rows = await session.scalars(
        select(Delivery)
        .where(Delivery.message_id == message_id)
        .order_by(Delivery.created_at, Delivery.id)
    )
    return [DeliveryRef.model_validate(row) for row in rows]


@router.post("", status_code=202)
async def create_message(
    body: MessageCreate,
    application: CurrentApplication,
    session: Session,
    response: Response,
    idempotency_key: Annotated[str | None, Header(min_length=1, max_length=255)] = None,
) -> MessageAccepted:
    """Store the message and one delivery per subscribed endpoint, in one transaction."""
    # ON CONFLICT lets the unique index decide, so two concurrent requests with the same
    # key cannot both insert. The second waits for the first to commit, then gets no row.
    message = await session.scalar(
        insert(Message)
        .values(
            id=uuid.uuid4(),
            application_id=application.id,
            event_type=body.event_type,
            payload=body.payload,
            idempotency_key=idempotency_key,
        )
        .on_conflict_do_nothing(
            index_elements=[Message.application_id, Message.idempotency_key],
            index_where=Message.idempotency_key.is_not(None),
        )
        .returning(Message)
    )
    if message is None:  # seen before: return the original and create nothing
        message = await session.scalar(
            select(Message).where(
                Message.application_id == application.id,
                Message.idempotency_key == idempotency_key,
            )
        )
        response.status_code = 200
        return MessageAccepted(
            id=message.id,
            event_type=message.event_type,
            created_at=message.created_at,
            deliveries=await _delivery_refs(session, message.id),
        )

    endpoints = await session.scalars(
        select(Endpoint.id).where(
            Endpoint.application_id == application.id,
            Endpoint.deleted_at.is_(None),
            Endpoint.disabled.is_(False),
            or_(
                func.cardinality(Endpoint.event_types) == 0,  # empty means every type
                any_(Endpoint.event_types) == body.event_type,
            ),
        )
    )
    session.add_all(
        Delivery(message_id=message.id, endpoint_id=endpoint_id, application_id=application.id)
        for endpoint_id in endpoints
    )
    await session.commit()

    return MessageAccepted(
        id=message.id,
        event_type=message.event_type,
        created_at=message.created_at,
        deliveries=await _delivery_refs(session, message.id),
    )


@router.get("")
async def list_messages(
    application: CurrentApplication,
    session: Session,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    before: uuid.UUID | None = None,
) -> MessagePage:
    rows, next_before = await paginate(
        session,
        Message,
        owner=Message.application_id == application.id,
        limit=limit,
        before=before,
    )
    return MessagePage(data=[MessageOut.model_validate(r) for r in rows], next_before=next_before)


@router.get("/{message_id}")
async def get_message(
    message_id: uuid.UUID, application: CurrentApplication, session: Session
) -> MessageDetail:
    message = await session.scalar(
        select(Message).where(Message.id == message_id, Message.application_id == application.id)
    )
    if message is None:
        raise not_found("Message")
    return MessageDetail(
        **MessageOut.model_validate(message).model_dump(),
        deliveries=await _delivery_refs(session, message.id),
    )
