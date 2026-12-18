"""Read-only, entity-agnostic endpoints to inspect records (handy to verify a
bulk action actually changed the data). Not part of the bulk action engine."""

from typing import Any

from fastapi import APIRouter, HTTPException, Query

from app.api.deps import Account, EntityIdPath, EntityIdQuery, Pool
from app.core.registry import get_entity

router = APIRouter(prefix="/entities", tags=["entities"])


def _columns(entity_type: str) -> tuple[str, str]:
    entity = get_entity(entity_type)
    cols = ["id", "account_id", *entity.updatable_fields, "updated_at"]
    return entity.table, ", ".join(cols)


@router.get("/{entity_type}", summary="List records of an entity for an account")
async def list_entities(
    entity_type: str,
    account: Account,
    pool: Pool,
    limit: int = Query(20, ge=1, le=500),
    afterId: EntityIdQuery = 0,
) -> dict[str, Any]:
    table, cols = _columns(entity_type)
    # S608: table and column names come from the entity registry, never from input.
    rows = await pool.fetch(
        f"SELECT {cols} FROM {table} WHERE account_id = $1 AND id > $2 ORDER BY id LIMIT $3",  # noqa: S608
        account,
        afterId,
        limit,
    )
    total = await pool.fetchval(
        f"SELECT count(*) FROM {table} WHERE account_id = $1",  # noqa: S608
        account,
    )
    return {"total": total, "data": [dict(r) for r in rows]}


@router.get("/{entity_type}/{entity_id}", summary="Get one record")
async def get_entity_record(
    entity_type: str, entity_id: EntityIdPath, account: Account, pool: Pool
) -> dict[str, Any]:
    table, cols = _columns(entity_type)
    row = await pool.fetchrow(
        f"SELECT {cols} FROM {table} WHERE id = $1 AND account_id = $2",  # noqa: S608
        entity_id,
        account,
    )
    if row is None:
        raise HTTPException(status_code=404, detail=f"{entity_type} not found")
    return dict(row)
