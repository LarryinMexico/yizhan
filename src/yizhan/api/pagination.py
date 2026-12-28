"""Keyset pagination (contracts section 3): newest first, and `before` means
"continue after this item". Unlike OFFSET it stays fast on deep pages and does not
skip or repeat rows when new ones are inserted."""

import uuid
from typing import Any

from sqlalchemy import select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from yizhan.api.errors import not_found


async def paginate(
    session: AsyncSession,
    model: Any,
    *,
    owner: Any,
    filters: tuple[Any, ...] = (),
    limit: int,
    before: uuid.UUID | None,
) -> tuple[list[Any], uuid.UUID | None]:
    """Return (rows, next_before). `owner` restricts to the calling tenant; it also
    applies when looking up `before`, so another tenant's ID cannot be used."""
    order = (model.created_at, model.id)
    query = select(model).where(owner, *filters)
    if before is not None:
        anchor = (await session.execute(select(*order).where(owner, model.id == before))).first()
        if anchor is None:
            raise not_found("Item given in `before`")
        query = query.where(tuple_(*order) < tuple_(*anchor))

    # Ask for one extra row to know whether another page exists.
    query = query.order_by(model.created_at.desc(), model.id.desc()).limit(limit + 1)
    rows = list(await session.scalars(query))
    if len(rows) > limit:
        return rows[:limit], rows[limit - 1].id
    return rows, None
