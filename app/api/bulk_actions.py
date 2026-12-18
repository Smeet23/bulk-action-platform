import csv
import hashlib
import io
import json
import re
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from itertools import islice
from typing import Annotated, Any, BinaryIO, Literal

import asyncpg
from fastapi import (
    APIRouter,
    Depends,
    File,
    Form,
    Header,
    HTTPException,
    Query,
    Request,
    Response,
    UploadFile,
)
from fastapi.concurrency import run_in_threadpool
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from app.api.deps import (
    Account,
    EntityIdQuery,
    Pool,
    current_account,
    decode_list_cursor,
    decode_log_cursor,
    encode_cursor,
    get_queues,
)
from app.config import get_settings
from app.core.entities.base import MAX_BIGINT, InvalidRequestError
from app.core.progress import publish_snapshot
from app.core.registry import ACTIONS, ENTITIES, get_action, get_entity
from app.core.views import action_view, item_view, stats_view
from app.db import DbConn, require_row
from app.queues import Queues

router = APIRouter(prefix="/bulk-actions", tags=["bulk-actions"], dependencies=[Depends(current_account)])

Qs = Annotated[Queues, Depends(get_queues)]
IdempotencyKey = Annotated[
    str | None,
    Header(
        alias="Idempotency-Key",
        min_length=1,
        max_length=255,
        description="Repeat a create safely: the same key returns the original action",
    ),
]

ACTION_STATUSES = {"scheduled", "queued", "running", "completed", "failed", "cancelled"}
ITEM_STATUSES = {"success", "failed", "skipped"}
CSV_CHUNK = 5000


# ------------------------------------------------------------------ models


class Target(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ids: list[Annotated[int, Field(strict=True, ge=1, le=MAX_BIGINT)]] | None = None
    filter: dict[str, Any] | None = None
    all: Literal[True] | None = None

    @model_validator(mode="after")
    def _exactly_one(self):
        if sum(x is not None for x in (self.ids, self.filter, self.all)) != 1:
            raise ValueError("target needs exactly one of 'ids', 'filter' or 'all'")
        if self.ids is not None:
            if not self.ids:
                raise ValueError("target.ids must not be empty")
            if len(self.ids) > get_settings().max_ids_per_request:
                raise ValueError(
                    f"target.ids is limited to {get_settings().max_ids_per_request}; "
                    "use a filter or a CSV upload for larger sets"
                )
        return self


class CreateBulkAction(BaseModel):
    # forbid: an accountId (or a typo) in the body is an error, not silently ignored
    model_config = ConfigDict(extra="forbid")

    entityType: str = "contact"
    actionType: str = "bulk_update"
    target: Target
    payload: dict[str, Any]
    batchSize: int | None = Field(default=None, ge=1)
    dedupeBy: str | None = Field(default=None, description="Skip repeated values of this field, e.g. email")
    scheduledAt: AwareDatetime | None = Field(default=None, description="Start later; needs a time zone")


def _parse_csv_id(raw: str) -> int | None:
    """None for anything that cannot be an id; the row is then logged as failed.
    ASCII digits only: str.isdigit() also accepts characters int() rejects."""
    if re.fullmatch(r"[0-9]{1,19}", raw) and 1 <= int(raw) <= MAX_BIGINT:
        return int(raw)
    return None


def _batch_size(requested: int | None, account_id: str) -> int:
    s = get_settings()
    size = min(requested or s.default_batch_size, s.max_batch_size)
    if s.rate_limit_enabled:
        # A batch bigger than the account's whole window could never be admitted.
        size = min(size, s.rate_limit_for(account_id))
    return size


def _check_start_time(when: datetime) -> None:
    now, days = datetime.now(UTC), get_settings().max_schedule_days
    if not now < when <= now + timedelta(days=days):
        raise InvalidRequestError(f"scheduledAt must be in the future and at most {days} days ahead")


def _sha256(file: BinaryIO) -> "hashlib._Hash":
    digest = hashlib.sha256()
    while chunk := file.read(1 << 20):
        digest.update(chunk)
    return digest


async def _store_csv_rows(
    conn: DbConn,
    action_id: uuid.UUID,
    reader: Iterator[list[str]],
    id_idx: int,
    fields: list[tuple[int, str]],
) -> None:
    """Stream rows into the work list in chunks. Any error rolls back the upload."""
    max_rows = get_settings().max_csv_rows

    def parse_chunk() -> list[list[str]]:
        return list(islice(reader, CSV_CHUNK))

    seq = 0
    try:
        while chunk := await run_in_threadpool(parse_chunk):
            seqs, ids, datas = [], [], []
            for cells in chunk:
                if not any(c.strip() for c in cells):
                    continue  # blank line
                if any("\x00" in c for c in cells):
                    raise InvalidRequestError(f"CSV row {seq + 1} contains NUL characters")
                raw_id = cells[id_idx].strip() if id_idx < len(cells) else ""
                seqs.append(seq)
                ids.append(_parse_csv_id(raw_id))
                datas.append({c: cells[i].strip() for i, c in fields if i < len(cells) and cells[i].strip()})
                seq += 1
            if seq > max_rows:
                raise InvalidRequestError(f"CSV is limited to {max_rows} rows; split the file")
            await conn.execute(
                "INSERT INTO bulk_action_items (action_id, seq, entity_id, data) "
                "SELECT $1, s, e, d FROM unnest($2::int[], $3::bigint[], $4::jsonb[]) AS u(s, e, d)",
                action_id,
                seqs,
                ids,
                datas,
            )
    except (UnicodeDecodeError, csv.Error) as e:
        raise InvalidRequestError(f"could not parse CSV: {e}") from None
    if seq == 0:
        raise InvalidRequestError("CSV has a header but no rows")


async def _insert_action(
    conn: DbConn,
    *,
    account: str,
    entity_type: str,
    action_type: str,
    source: str,
    target: dict[str, Any],
    payload: dict[str, Any],
    batch_size: int,
    dedupe_by: str | None,
    scheduled_at: datetime | None,
    key: str | None,
    request_hash: str | None,
) -> tuple[dict[str, Any], bool]:
    """Returns (action, created). created is False when the key was used before.
    A concurrent request with the same key waits here until the first commits."""
    row = await conn.fetchrow(
        "INSERT INTO bulk_actions (id, account_id, entity_type, action_type, source, target, "
        "payload, status, batch_size, dedupe_by, scheduled_at, idempotency_key, request_hash) "
        "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) "
        "ON CONFLICT (account_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING "
        "RETURNING *",
        uuid.uuid4(),
        account,
        entity_type,
        action_type,
        source,
        target,
        payload,
        "scheduled" if scheduled_at else "queued",
        batch_size,
        dedupe_by,
        scheduled_at,
        key,
        request_hash,
    )
    if row is not None:
        # Checked only now: a retry may arrive after the start time and must still
        # find its action. Raising rolls the insert back.
        if scheduled_at is not None:
            _check_start_time(scheduled_at)
        return dict(row), True
    existing = require_row(
        await conn.fetchrow(
            "SELECT * FROM bulk_actions WHERE account_id = $1 AND idempotency_key = $2", account, key
        ),
        "action for the idempotency key",
    )
    if existing["request_hash"] != request_hash:
        raise InvalidRequestError("Idempotency-Key was already used for a different request")
    return existing, False


async def _respond(row: dict[str, Any], created: bool, queues: Queues, response: Response) -> dict[str, Any]:
    if row["status"] == "queued":  # on a replay too: the first attempt may have died before this
        await queues.enqueue_plan(str(row["id"]))
    if not created:
        response.headers["Idempotency-Replayed"] = "true"
    return action_view(row)


# ---------------------------------------------------------------- registry


@router.get("/registry", summary="Registered bulk actions and entities")
async def registry() -> dict[str, Any]:
    return {
        "actions": [{"type": h.type, "supportsCsv": h.supports_csv} for h in ACTIONS.values()],
        "entities": [
            {
                "name": e.name,
                "updatableFields": e.updatable_fields,
                "filterableFields": sorted(e.filterable),
                "dedupeFields": sorted(e.dedupe_fields),
            }
            for e in ENTITIES.values()
        ],
    }


# ------------------------------------------------------------------ create


@router.post("", status_code=202, summary="Create a bulk action (target by ids or filter)")
async def create_bulk_action(
    body: CreateBulkAction,
    account: Account,
    pool: Pool,
    queues: Qs,
    response: Response,
    idempotency_key: IdempotencyKey = None,
) -> dict[str, Any]:
    entity = get_entity(body.entityType)
    handler = get_action(body.actionType)
    payload = handler.validate_payload(entity, body.payload)
    dedupe_by = entity.validate_dedupe_by(body.dedupeBy)
    target: dict[str, Any]
    if body.target.filter is not None:
        entity.build_filter(body.target.filter, first_param=1)  # validate early, fail fast
        source, target = "filter", {"filter": body.target.filter}
    elif body.target.all:
        source, target = "all", {"all": True}
    else:
        source, target = "ids", {"idCount": len(body.target.ids or [])}

    request = json.dumps(body.model_dump(mode="json"), sort_keys=True).encode()
    async with pool.acquire() as conn, conn.transaction():
        row, created = await _insert_action(
            conn,
            account=account,
            entity_type=entity.name,
            action_type=handler.type,
            source=source,
            target=target,
            payload=payload,
            batch_size=_batch_size(body.batchSize, account),
            dedupe_by=dedupe_by,
            scheduled_at=body.scheduledAt,
            key=idempotency_key,
            request_hash=hashlib.sha256(request).hexdigest() if idempotency_key else None,
        )
        if created and source == "ids":
            # Straight into the work list, like CSV rows: the action row stays small.
            await conn.execute(
                "INSERT INTO bulk_action_items (action_id, seq, entity_id) "
                "SELECT $1, (u.ord - 1)::int, u.id "
                "FROM unnest($2::bigint[]) WITH ORDINALITY AS u(id, ord)",
                row["id"],
                body.target.ids,
            )
    return await _respond(row, created, queues, response)


@router.post("/csv", status_code=202, summary="Create a bulk action from a CSV of per-row values")
async def create_bulk_action_csv(
    account: Account,
    pool: Pool,
    queues: Qs,
    response: Response,
    file: Annotated[UploadFile, File(description="CSV with an 'id' column plus field columns")],
    entityType: Annotated[str, Form()] = "contact",
    actionType: Annotated[str, Form()] = "bulk_update",
    batchSize: Annotated[int | None, Form(ge=1)] = None,
    dedupeBy: Annotated[str | None, Form(description="Skip repeated values, e.g. email")] = None,
    scheduledAt: Annotated[AwareDatetime | None, Form(description="Start later; needs a time zone")] = None,
    idempotency_key: IdempotencyKey = None,
) -> dict[str, Any]:
    entity = get_entity(entityType)
    handler = get_action(actionType)
    if not handler.supports_csv:
        raise InvalidRequestError(f"action '{handler.type}' does not accept CSV input")
    dedupe_by = entity.validate_dedupe_by(dedupeBy)

    request_hash = None
    if idempotency_key:
        digest = await run_in_threadpool(_sha256, file.file)
        digest.update(
            json.dumps(["csv", entityType, actionType, batchSize, dedupeBy, str(scheduledAt)]).encode()
        )
        request_hash = digest.hexdigest()
        await file.seek(0)

    text = io.TextIOWrapper(file.file, encoding="utf-8-sig", newline="")
    reader = csv.reader(text)
    try:
        header = await run_in_threadpool(next, reader, None)
    except (UnicodeDecodeError, csv.Error) as e:
        raise InvalidRequestError(f"could not parse CSV: {e}") from None
    if not header:
        raise InvalidRequestError("CSV is empty")
    columns = [h.strip() for h in header]
    if len(set(columns)) != len(columns):
        raise InvalidRequestError("CSV has duplicate column names")
    handler.validate_csv_columns(entity, columns)
    id_idx = columns.index("id")
    fields = [(i, c) for i, c in enumerate(columns) if i != id_idx]

    async with pool.acquire() as conn, conn.transaction():
        row, created = await _insert_action(
            conn,
            account=account,
            entity_type=entity.name,
            action_type=handler.type,
            source="csv",
            target={"filename": file.filename, "columns": columns},
            payload={},
            batch_size=_batch_size(batchSize, account),
            dedupe_by=dedupe_by,
            scheduled_at=scheduledAt,
            key=idempotency_key,
            request_hash=request_hash,
        )
        if created:
            await _store_csv_rows(conn, row["id"], reader, id_idx, fields)
    return await _respond(row, created, queues, response)


# -------------------------------------------------------------------- read


@router.get("", summary="List bulk actions (newest first)")
async def list_bulk_actions(
    account: Account,
    pool: Pool,
    status: str | None = Query(None, description="comma separated, e.g. queued,running"),
    limit: int = Query(20, ge=1, le=100),
    cursor: str | None = None,
) -> dict[str, Any]:
    clauses = ["account_id = $1"]
    params: list[Any] = [account]
    if status:
        wanted = [s.strip() for s in status.split(",") if s.strip()]
        bad = set(wanted) - ACTION_STATUSES
        if bad:
            raise InvalidRequestError(f"unknown status {sorted(bad)}; use {sorted(ACTION_STATUSES)}")
        params.append(wanted)
        clauses.append(f"status = ANY(${len(params)}::text[])")
    if cursor:
        params += decode_list_cursor(cursor)
        clauses.append(f"(created_at, id) < (${len(params) - 1}, ${len(params)})")
    params.append(limit + 1)
    where = " AND ".join(clauses)
    rows = await pool.fetch(
        f"SELECT * FROM bulk_actions WHERE {where} "  # noqa: S608 (fixed clauses, values bound)
        f"ORDER BY created_at DESC, id DESC LIMIT ${len(params)}",
        *params,
    )
    page = rows[:limit]
    next_cursor = (
        encode_cursor([page[-1]["created_at"].isoformat(), str(page[-1]["id"])])
        if len(rows) > limit
        else None
    )
    return {"data": [action_view(dict(r)) for r in page], "nextCursor": next_cursor}


async def _get_action_row(pool: asyncpg.Pool, account: str, action_id: uuid.UUID) -> dict[str, Any]:
    """Another account's action is a 404, not a 403, so ids cannot be probed."""
    row = await pool.fetchrow(
        "SELECT * FROM bulk_actions WHERE id = $1 AND account_id = $2", action_id, account
    )
    if row is None:
        raise HTTPException(status_code=404, detail="bulk action not found")
    return dict(row)


@router.get("/{action_id}", summary="Bulk action details")
async def get_bulk_action(action_id: uuid.UUID, account: Account, pool: Pool) -> dict[str, Any]:
    return action_view(await _get_action_row(pool, account, action_id))


@router.get("/{action_id}/stats", summary="Success / failure / skipped summary and progress")
async def get_bulk_action_stats(action_id: uuid.UUID, account: Account, pool: Pool) -> dict[str, Any]:
    return stats_view(await _get_action_row(pool, account, action_id))


@router.get("/{action_id}/logs", summary="Per-entity logs, filterable, cursor-paginated")
async def get_bulk_action_logs(
    action_id: uuid.UUID,
    account: Account,
    pool: Pool,
    status: str | None = Query(None, description="comma separated: success,failed,skipped"),
    entityId: EntityIdQuery | None = None,
    limit: int = Query(100, ge=1, le=1000),
    cursor: str | None = None,
) -> dict[str, Any]:
    await _get_action_row(pool, account, action_id)
    params: list[Any] = [action_id]
    clauses = ["action_id = $1", "status IS NOT NULL"]
    if status:
        wanted = [s.strip() for s in status.split(",") if s.strip()]
        bad = set(wanted) - ITEM_STATUSES
        if bad:
            raise InvalidRequestError(f"unknown status {sorted(bad)}; use {sorted(ITEM_STATUSES)}")
        params.append(wanted)
        clauses.append(f"status = ANY(${len(params)}::text[])")
    if entityId is not None:
        params.append(entityId)
        clauses.append(f"entity_id = ${len(params)}")
    if cursor:
        params.append(decode_log_cursor(cursor))
        clauses.append(f"seq > ${len(params)}")
    params.append(limit + 1)
    rows = await pool.fetch(
        f"SELECT * FROM bulk_action_items WHERE {' AND '.join(clauses)} "  # noqa: S608 (fixed clauses, values bound)
        f"ORDER BY seq LIMIT ${len(params)}",
        *params,
    )
    page = rows[:limit]
    next_cursor = encode_cursor(page[-1]["seq"]) if len(rows) > limit else None
    return {"data": [item_view(dict(r)) for r in page], "nextCursor": next_cursor}


# ------------------------------------------------------------------ cancel


@router.post("/{action_id}/cancel", summary="Cancel a bulk action that has not finished")
async def cancel_bulk_action(
    action_id: uuid.UUID, account: Account, pool: Pool, request: Request
) -> dict[str, Any]:
    """Unprocessed entities are marked skipped ('action cancelled') as their
    batches come up; batches already in flight finish normally."""
    async with pool.acquire() as conn, conn.transaction():
        row = await conn.fetchrow(
            "SELECT * FROM bulk_actions WHERE id = $1 AND account_id = $2 FOR UPDATE", action_id, account
        )
        if row is None:
            raise HTTPException(status_code=404, detail="bulk action not found")
        if row["status"] not in ("scheduled", "queued", "running"):
            raise HTTPException(status_code=409, detail=f"cannot cancel a {row['status']} action")
        # Not planned yet: nothing will ever settle, so close it out now.
        finished = "now()" if row["total"] is None else "NULL"
        row = await conn.fetchrow(
            f"UPDATE bulk_actions SET status = 'cancelled', completed_at = {finished}, "  # noqa: S608 (constant)
            f"updated_at = now() WHERE id = $1 RETURNING *",
            action_id,
        )
    updated = require_row(row, "cancelled action")
    await publish_snapshot(request.app.state.redis, updated)
    return action_view(updated)
