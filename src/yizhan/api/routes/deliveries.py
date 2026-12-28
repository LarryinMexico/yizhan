import uuid
from typing import Annotated, Literal

from fastapi import APIRouter, Query, Request
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.api.auth import CurrentApplication, Session
from yizhan.api.errors import ApiError, not_found
from yizhan.api.pagination import paginate
from yizhan.api.routes.messages import publish_first_attempts
from yizhan.api.schemas import AttemptOut, DeliveryDetail, DeliveryOut, DeliveryPage
from yizhan.db.models import PENDING, Application, Attempt, Delivery

router = APIRouter(prefix="/v1/deliveries", tags=["deliveries"])


async def owned_delivery(
    session: AsyncSession, application: Application, delivery_id: uuid.UUID
) -> Delivery:
    delivery = await session.scalar(
        select(Delivery).where(
            Delivery.id == delivery_id, Delivery.application_id == application.id
        )
    )
    if delivery is None:
        raise not_found("Delivery")
    return delivery


@router.get("")
async def list_deliveries(
    application: CurrentApplication,
    session: Session,
    status: Literal["pending", "succeeded", "failed"] | None = None,
    endpoint_id: uuid.UUID | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    before: uuid.UUID | None = None,
) -> DeliveryPage:
    filters = []
    if status is not None:
        filters.append(Delivery.status == status)
    if endpoint_id is not None:
        filters.append(Delivery.endpoint_id == endpoint_id)
    rows, next_before = await paginate(
        session,
        Delivery,
        owner=Delivery.application_id == application.id,
        filters=tuple(filters),
        limit=limit,
        before=before,
    )
    return DeliveryPage(data=[DeliveryOut.model_validate(r) for r in rows], next_before=next_before)


@router.get("/{delivery_id}")
async def get_delivery(
    delivery_id: uuid.UUID, application: CurrentApplication, session: Session
) -> DeliveryDetail:
    delivery = await owned_delivery(session, application, delivery_id)
    attempts = await session.scalars(
        select(Attempt).where(Attempt.delivery_id == delivery.id).order_by(Attempt.attempt_no)
    )
    return DeliveryDetail(
        **DeliveryOut.model_validate(delivery).model_dump(),
        attempts=[AttemptOut.model_validate(a) for a in attempts],
    )


@router.post("/{delivery_id}/replay", status_code=202)
async def replay_delivery(
    delivery_id: uuid.UUID, application: CurrentApplication, session: Session, request: Request
) -> DeliveryOut:
    """Send a finished delivery again, as a new delivery. The original keeps its history."""
    original = await owned_delivery(session, application, delivery_id)
    if original.status == PENDING:
        raise ApiError(409, "conflict", "Delivery is still pending")
    replay = Delivery(
        message_id=original.message_id,
        endpoint_id=original.endpoint_id,
        application_id=original.application_id,
        replay_of=original.id,
    )
    session.add(replay)
    await session.commit()
    await session.refresh(replay)  # the database filled in the defaults
    await publish_first_attempts(request.app.state.producer, [replay])
    return DeliveryOut.model_validate(replay)
