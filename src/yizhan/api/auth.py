"""API keys (contracts section 3). Only the SHA-256 hash of a key is stored: the server
never needs the key again, only to recognise it. A key has 256 random bits, so a fast
unsalted hash is enough (contracts section 2)."""

import hashlib
import secrets
from typing import Annotated

from fastapi import Depends
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.api.errors import ApiError
from yizhan.db.models import ApiKey, Application
from yizhan.db.session import get_session

KEY_PREFIX = "yz_"
_bearer = HTTPBearer(auto_error=False)  # we raise our own error shape


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def generate_api_key() -> tuple[str, str, str]:
    """Return (key, hash to store, prefix to display)."""
    key = KEY_PREFIX + secrets.token_urlsafe(32)
    return key, hash_api_key(key), key[:12]


async def require_application(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)],
    session: Annotated[AsyncSession, Depends(get_session)],
) -> Application:
    application = None
    if credentials is not None:
        application = await session.scalar(
            select(Application)
            .join(ApiKey, ApiKey.application_id == Application.id)
            .where(
                ApiKey.key_hash == hash_api_key(credentials.credentials),
                ApiKey.revoked_at.is_(None),
            )
        )
    if application is None:
        raise ApiError(
            401, "unauthorized", "Missing or invalid API key", {"WWW-Authenticate": "Bearer"}
        )
    return application


CurrentApplication = Annotated[Application, Depends(require_application)]
Session = Annotated[AsyncSession, Depends(get_session)]
