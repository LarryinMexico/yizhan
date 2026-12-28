import base64
import secrets
import uuid
from datetime import UTC, datetime

from fastapi import APIRouter, Request, Response
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.api.auth import CurrentApplication, Session
from yizhan.api.errors import ApiError, not_found
from yizhan.api.schemas import (
    EndpointCreate,
    EndpointCreated,
    EndpointList,
    EndpointOut,
    EndpointPatch,
)
from yizhan.db.models import Application, Endpoint
from yizhan.delivery.urlrules import InvalidEndpointUrl, validate_endpoint_url

router = APIRouter(prefix="/v1/endpoints", tags=["endpoints"])


def generate_secret() -> str:
    """The signing secret. Unlike an API key it must be stored as is: we sign with it."""
    return "whsec_" + base64.b64encode(secrets.token_bytes(32)).decode()


def _check_url(request: Request, url: str) -> None:
    try:
        validate_endpoint_url(
            url, allow_insecure=request.app.state.settings.allow_insecure_endpoints
        )
    except InvalidEndpointUrl as exc:
        raise ApiError(422, "validation_error", exc.reason) from exc


async def _owned_endpoint(
    session: AsyncSession, application: Application, endpoint_id: uuid.UUID
) -> Endpoint:
    endpoint = await session.scalar(
        select(Endpoint).where(
            Endpoint.id == endpoint_id,
            Endpoint.application_id == application.id,
            Endpoint.deleted_at.is_(None),
        )
    )
    if endpoint is None:
        raise not_found("Endpoint")
    return endpoint


@router.post("", status_code=201)
async def create_endpoint(
    body: EndpointCreate, request: Request, application: CurrentApplication, session: Session
) -> EndpointCreated:
    _check_url(request, body.url)

    # Lock the application row, so concurrent requests count and insert one at a time.
    await session.execute(
        select(Application.id).where(Application.id == application.id).with_for_update()
    )
    count = await session.scalar(
        select(func.count())
        .select_from(Endpoint)
        .where(Endpoint.application_id == application.id, Endpoint.deleted_at.is_(None))
    )
    if count >= application.endpoint_limit:
        raise ApiError(
            422, "validation_error", f"Endpoint limit of {application.endpoint_limit} reached"
        )

    endpoint = Endpoint(
        application_id=application.id,
        url=body.url,
        description=body.description,
        event_types=body.event_types,
        secret=generate_secret(),
    )
    session.add(endpoint)
    await session.commit()
    await session.refresh(endpoint)
    return EndpointCreated.model_validate(endpoint, from_attributes=True)


@router.get("")
async def list_endpoints(application: CurrentApplication, session: Session) -> EndpointList:
    rows = await session.scalars(
        select(Endpoint)
        .where(Endpoint.application_id == application.id, Endpoint.deleted_at.is_(None))
        .order_by(Endpoint.created_at.desc(), Endpoint.id.desc())
    )
    return EndpointList(data=[EndpointOut.model_validate(row) for row in rows])


@router.get("/{endpoint_id}")
async def get_endpoint(
    endpoint_id: uuid.UUID, application: CurrentApplication, session: Session
) -> EndpointOut:
    return EndpointOut.model_validate(await _owned_endpoint(session, application, endpoint_id))


@router.patch("/{endpoint_id}")
async def patch_endpoint(
    endpoint_id: uuid.UUID,
    body: EndpointPatch,
    request: Request,
    application: CurrentApplication,
    session: Session,
) -> EndpointOut:
    endpoint = await _owned_endpoint(session, application, endpoint_id)
    changes = body.model_dump(exclude_unset=True)
    if "url" in changes:
        _check_url(request, changes["url"])
    for field, value in changes.items():
        setattr(endpoint, field, value)
    await session.commit()
    return EndpointOut.model_validate(endpoint)


@router.delete("/{endpoint_id}", status_code=204)
async def delete_endpoint(
    endpoint_id: uuid.UUID, application: CurrentApplication, session: Session
) -> Response:
    endpoint = await _owned_endpoint(session, application, endpoint_id)
    endpoint.deleted_at = datetime.now(UTC)  # soft delete: its deliveries still refer to it
    await session.commit()
    return Response(status_code=204)
