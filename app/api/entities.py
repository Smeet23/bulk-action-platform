"""Read-only, entity-agnostic endpoints to inspect records (handy to verify a
bulk action actually changed the data). Not part of the bulk action engine."""

from typing import Annotated, Any

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Query

from app.api.deps import get_pool
from app.core.registry import get_entity

router = APIRouter(prefix="/entities", tags=["entities"])
Pool = Annotated[asyncpg.Pool, Depends(get_pool)]


def _columns(entity_type: str) -> tuple[str, str]:
    entity = get_entity(entity_type)
    cols = ["id", "account_id", *entity.updatable_fields, "updated_at"]
    return entity.table, ", ".join(cols)


@router.get("/{entity_type}", summary="List records of an entity for an account")
async def list_entities(
    entity_type: str,
    pool: Pool,
    accountId: str,
    limit: int = Query(20, ge=1, le=500),
    afterId: int = 0,
) -> dict[str, Any]:
    table, cols = _columns(entity_type)
    # S608: table and column names come from the entity registry, never from input.
    rows = await pool.fetch(
        f"SELECT {cols} FROM {table} WHERE account_id = $1 AND id > $2 ORDER BY id LIMIT $3",  # noqa: S608
        accountId,
        afterId,
        limit,
    )
    total = await pool.fetchval(
        f"SELECT count(*) FROM {table} WHERE account_id = $1",  # noqa: S608
        accountId,
    )
    return {"total": total, "data": [dict(r) for r in rows]}


@router.get("/{entity_type}/{entity_id}", summary="Get one record")
async def get_entity_record(entity_type: str, entity_id: int, pool: Pool) -> dict[str, Any]:
    table, cols = _columns(entity_type)
    row = await pool.fetchrow(f"SELECT {cols} FROM {table} WHERE id = $1", entity_id)  # noqa: S608
    if row is None:
        raise HTTPException(status_code=404, detail=f"{entity_type} not found")
    return dict(row)
