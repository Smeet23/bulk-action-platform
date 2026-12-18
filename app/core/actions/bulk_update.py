"""Bulk Update: set one or more fields on many entities.

Two input modes share this handler:
  - ids/filter: every item gets the same `payload.updates`
  - csv:        every item carries its own values in `item.data`
"""

from typing import Any

import asyncpg

from app.core.actions.base import BatchContext, BulkActionHandler, Item, Outcome
from app.core.entities.base import EntityDefinition, InvalidRequestError
from app.db import DbConn

# Errors caused by the values being written; retrying cannot fix them.
_ENTITY_ERRORS = (asyncpg.IntegrityConstraintViolationError, asyncpg.DataError)


class BulkUpdateHandler(BulkActionHandler):
    type = "bulk_update"
    supports_csv = True

    def validate_payload(self, entity: EntityDefinition, payload: dict[str, Any]) -> dict[str, Any]:
        updates = payload.get("updates")
        if not isinstance(updates, dict) or not updates:
            raise InvalidRequestError("payload.updates must be a non-empty object of field -> value")
        return {"updates": entity.validate_updates(updates)}

    def validate_csv_columns(self, entity: EntityDefinition, columns: list[str]) -> None:
        if "id" not in columns:
            raise InvalidRequestError("CSV must have an 'id' column")
        unknown = [c for c in columns if c != "id" and c not in entity.updatable_fields]
        if unknown:
            raise InvalidRequestError(
                f"unknown CSV columns {unknown}; updatable fields: {entity.updatable_fields}"
            )
        if len(columns) < 2:
            raise InvalidRequestError("CSV needs at least one field column besides 'id'")

    async def process_batch(self, conn: DbConn, ctx: BatchContext, items: list[Item]) -> list[Outcome]:
        entity = ctx.entity
        outcomes: dict[int, Outcome] = {}
        default_updates = ctx.payload.get("updates", {})

        # 1. Resolve each item's effective update; per-row validation for CSV.
        wanted: dict[int, list[tuple[int, dict[str, Any]]]] = {}  # entity_id -> [(seq, updates)]
        for it in items:
            if it.entity_id is None:
                outcomes[it.seq] = Outcome(it.seq, "failed", "missing or invalid id")
                continue
            if it.data is None:
                updates = default_updates
            else:
                try:
                    updates = entity.validate_updates(it.data)
                except InvalidRequestError as e:
                    outcomes[it.seq] = Outcome(it.seq, "failed", f"validation: {e}")
                    continue
                if not updates:
                    outcomes[it.seq] = Outcome(it.seq, "skipped", "no values to update")
                    continue
            wanted.setdefault(it.entity_id, []).append((it.seq, updates))

        if not wanted:
            return [outcomes[it.seq] for it in items]

        # 2. Lock and read current values (scoped to the account: an id from
        #    another account is indistinguishable from a missing one). Always in
        #    id order, so overlapping actions wait for each other, not deadlock.
        fields = sorted({f for rows in wanted.values() for _, u in rows for f in u})
        cols = ", ".join(fields)
        rows = await conn.fetch(
            f"SELECT id, {cols} FROM {entity.table} "  # noqa: S608 (identifiers from the entity registry, values bound)
            f"WHERE account_id = $1 AND id = ANY($2::bigint[]) ORDER BY id FOR UPDATE",
            ctx.account_id,
            list(wanted),
        )
        current = {r["id"]: dict(r) for r in rows}

        # 3. Decide per entity. Several rows for one entity in a batch are
        #    merged in seq order (later row wins), like applying them in turn.
        changes: dict[int, dict[str, Any]] = {}
        change_seqs: dict[int, list[int]] = {}
        for eid, seq_updates in wanted.items():
            if eid not in current:
                for seq, _ in seq_updates:
                    outcomes[seq] = Outcome(seq, "failed", "entity not found in account")
                continue
            merged: dict[str, Any] = {}
            for _, u in sorted(seq_updates, key=lambda x: x[0]):
                merged.update(u)
            diff = {f: v for f, v in merged.items() if current[eid].get(f) != v}
            if not diff:
                for seq, _ in seq_updates:
                    outcomes[seq] = Outcome(seq, "skipped", "no changes: values already set")
                continue
            changes[eid] = diff
            change_seqs[eid] = [seq for seq, _ in seq_updates]

        # 4. Apply. Fast path: one set-based UPDATE for the batch. If a
        #    constraint fails (e.g. duplicate email), redo row by row inside
        #    savepoints so only the offending entities fail. Other errors
        #    (deadlock, lost connection) are nobody's data: they propagate, the
        #    transaction rolls back and the whole batch is retried.
        if changes:
            try:
                async with conn.transaction():
                    await self._apply(conn, ctx, changes)
                failed: dict[int, str] = {}
            except _ENTITY_ERRORS:
                failed = {}
                for eid, diff in changes.items():
                    try:
                        async with conn.transaction():
                            await self._apply(conn, ctx, {eid: diff})
                    except _ENTITY_ERRORS as e:
                        failed[eid] = _describe_pg_error(e)
            for eid, seqs in change_seqs.items():
                for seq in seqs:
                    if eid in failed:
                        outcomes[seq] = Outcome(seq, "failed", failed[eid])
                    else:
                        outcomes[seq] = Outcome(seq, "success")

        return [outcomes[it.seq] for it in items]

    async def _apply(self, conn: DbConn, ctx: BatchContext, changes: dict[int, dict[str, Any]]) -> None:
        entity = ctx.entity
        fields = sorted({f for diff in changes.values() for f in diff})
        # Each column is only overwritten when that row's JSON carries the key,
        # so rows in one statement can change different fields.
        set_clauses = ", ".join(
            f"{f} = CASE WHEN v.d ? '{f}' THEN (v.d->>'{f}')::{entity.column_types[f]} ELSE t.{f} END"
            for f in fields
        )
        await conn.execute(
            f"UPDATE {entity.table} AS t SET {set_clauses}, updated_at = now() "  # noqa: S608 (identifiers from the entity registry, values bound)
            f"FROM unnest($2::bigint[], $3::jsonb[]) AS v(id, d) "
            f"WHERE t.id = v.id AND t.account_id = $1",
            ctx.account_id,
            list(changes),
            list(changes.values()),
        )


def _describe_pg_error(e: asyncpg.PostgresError) -> str:
    if isinstance(e, asyncpg.UniqueViolationError):
        return f"conflict: {e.detail or 'duplicate value violates a unique constraint'}"
    return f"database error: {type(e).__name__}"
