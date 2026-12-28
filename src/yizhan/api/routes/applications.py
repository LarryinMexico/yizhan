import uuid

from fastapi import APIRouter, Request

from yizhan.api.auth import Session, generate_api_key
from yizhan.api.ratelimit import limit_signup
from yizhan.api.schemas import ApplicationCreate, ApplicationCreated
from yizhan.db.models import ApiKey, Application

router = APIRouter(prefix="/v1/applications", tags=["applications"])


@router.post("", status_code=201)
async def create_application(
    body: ApplicationCreate, session: Session, request: Request
) -> ApplicationCreated:
    """Sign up: create a tenant and its first API key. The key is shown only here."""
    settings = request.app.state.settings
    await limit_signup(
        request.app.state.redis,
        request,
        settings.rate_limit_signups_per_hour,
        settings.trusted_proxy_cidrs,
    )
    application = Application(id=uuid.uuid4(), name=body.name)
    key, key_hash, prefix = generate_api_key()
    session.add(application)
    await session.flush()  # the application row must exist before the key that references it
    session.add(ApiKey(application_id=application.id, key_hash=key_hash, prefix=prefix))
    await session.commit()
    return ApplicationCreated(id=application.id, name=application.name, api_key=key)
