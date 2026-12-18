"""Action-agnostic engine: plan an action into batches, then run batches.

Invariants that make retries and crashes safe:
  * The target set is snapshotted into bulk_action_items once (plan step is
    one transaction; re-running it after success is a no-op).
  * A batch only touches its items whose status IS NULL, locked FOR UPDATE,
    and writes outcomes + counter increments in the same transaction. A
    re-run of a committed batch therefore finds nothing to do.
  * Completion is detected by whichever batch makes processed == total,
    using a conditional UPDATE so exactly one worker flips the status.
"""

import logging
import math
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import asyncpg

from app.config import get_settings
from app.core.actions.base import BatchContext, Item, Outcome
from app.core.entities.base import EntityDefinition
from app.core.registry import get_action, get_entity
from app.db import DbConn, require_row

log = logging.getLogger(__name__)

TERMINAL = ("completed", "failed", "cancelled")

# Called after a batch commits with the action's fresh counters (used for SSE).
ProgressHook = Callable[[dict[str, Any]], Awaitable[None]]
# Returns ms to wait before `n` entities may be processed for an account (0 = go).
RateGate = Callable[[str, int], Awaitable[int]]


@dataclass
class PlanResult:
    total: int
    batches: int


@dataclass
class BatchResult:
    processed: int = 0
    delay_ms: int = 0  # >0: rate limited, caller should retry the job later


# ---------------------------------------------------------------- planning


async def plan_action(pool: asyncpg.Pool, action_id: str) -> PlanResult | None:
    """Snapshot targets into items (once) and return how many batches to enqueue.
    Returns None if the action is already finished."""
    async with pool.acquire() as conn, conn.transaction():
        action = await conn.fetchrow("SELECT * FROM bulk_actions WHERE id = $1 FOR UPDATE", action_id)
        if action is None or action["status"] in TERMINAL:
            return None

        if action["total"] is None:
            entity = get_entity(action["entity_type"])
            if action["source"] in ("filter", "all"):
                where = "TRUE"
                params: list[Any] = []
                if action["source"] == "filter":
                    where, params = entity.build_filter(action["target"]["filter"], first_param=3)
                await conn.execute(
                    f"INSERT INTO bulk_action_items (action_id, seq, entity_id) "  # noqa: S608 (registry identifiers + build_filter, values bound)
                    f"SELECT $1, (row_number() OVER (ORDER BY id) - 1)::int, id "
                    f"FROM {entity.table} WHERE account_id = $2 AND {where} "
                    f"ON CONFLICT DO NOTHING",
                    action_id,
                    action["account_id"],
                    *params,
                )
            # ids and csv: the request already wrote the items.
            duplicates = 0
            if action["dedupe_by"]:
                duplicates = await _skip_duplicates(conn, action, entity)
            total = await conn.fetchval(
                "SELECT count(*) FROM bulk_action_items WHERE action_id = $1", action_id
            )
            # A tiny batchSize on a huge action would flood the queue with jobs.
            batch_size = max(action["batch_size"], math.ceil(total / get_settings().max_batches_per_action))
            await conn.execute(
                "UPDATE bulk_actions SET total = $2, batch_size = $3, status = 'running', "
                "skipped_count = $4, started_at = coalesce(started_at, now()), updated_at = now() "
                "WHERE id = $1",
                action_id,
                total,
                batch_size,
                duplicates,
            )
            if total == 0:
                await conn.execute(
                    "UPDATE bulk_actions SET status = 'completed', completed_at = now(), "
                    "updated_at = now() WHERE id = $1",
                    action_id,
                )
                return PlanResult(0, 0)
        else:
            total, batch_size = action["total"], action["batch_size"]

    return PlanResult(total, math.ceil(total / batch_size))


async def _skip_duplicates(conn: DbConn, action: asyncpg.Record, entity: EntityDefinition) -> int:
    """Keep the first item for each value of the dedupe field and mark the rest as
    skipped. Done here, before any batch exists, because duplicates can land in
    different batches. The value is the one in the CSV row, or else the record's own.
    Items without a matching record take no part: they fail later with their own reason."""
    name = entity.validate_dedupe_by(action["dedupe_by"])
    result = await conn.execute(
        f"WITH keyed AS ("  # noqa: S608 (identifiers from the entity registry, values bound)
        f"  SELECT i.seq, lower(btrim(coalesce(nullif(i.data->>'{name}', ''), t.{name}))) AS key"
        f"  FROM bulk_action_items i JOIN {entity.table} t ON t.id = i.entity_id AND t.account_id = $2"
        f"  WHERE i.action_id = $1"
        f"), ranked AS ("
        f"  SELECT seq, first_value(seq) OVER (PARTITION BY key ORDER BY seq) AS first_seq"
        f"  FROM keyed WHERE key <> ''"
        f") UPDATE bulk_action_items i SET status = 'skipped', processed_at = now(), "
        f"reason = 'duplicate {name}, first seen at seq ' || r.first_seq "
        f"FROM ranked r WHERE i.action_id = $1 AND i.seq = r.seq AND r.seq <> r.first_seq",
        action["id"],
        action["account_id"],
    )
    return int(result.split()[-1])


async def fail_unplanned_action(pool: asyncpg.Pool, action_id: str, reason: str) -> None:
    """Called when planning has exhausted its retries. Only touches an action that
    was never planned: once planned, its batches decide how it ends."""
    await pool.execute(
        "UPDATE bulk_actions SET status = 'failed', error = $2, completed_at = now(), updated_at = now() "
        "WHERE id = $1 AND status = 'queued' AND total IS NULL",
        action_id,
        reason,
    )


# ----------------------------------------------------------- batch running


async def run_batch(
    pool: asyncpg.Pool,
    action_id: str,
    batch_no: int,
    *,
    rate_gate: RateGate | None = None,
    on_progress: ProgressHook | None = None,
) -> BatchResult:
    async with pool.acquire() as conn:
        action = await conn.fetchrow("SELECT * FROM bulk_actions WHERE id = $1", action_id)
        if action is None:
            return BatchResult()
        size = action["batch_size"]
        lo, hi = batch_no * size, (batch_no + 1) * size

        if action["status"] == "cancelled":
            snapshot = await _settle_remaining(conn, action_id, lo, hi, "skipped", "action cancelled")
            if snapshot and on_progress:
                await on_progress(snapshot)
            return BatchResult()
        if action["status"] != "running":
            return BatchResult()

        pending = await conn.fetchval(
            "SELECT count(*) FROM bulk_action_items "
            "WHERE action_id = $1 AND seq >= $2 AND seq < $3 AND status IS NULL",
            action_id,
            lo,
            hi,
        )
        if pending == 0:
            return BatchResult()  # already done (retry / duplicate delivery)

        if rate_gate is not None:
            wait_ms = await rate_gate(action["account_id"], pending)
            if wait_ms > 0:
                return BatchResult(delay_ms=wait_ms)

        entity = get_entity(action["entity_type"])
        handler = get_action(action["action_type"])
        ctx = BatchContext(action_id, action["account_id"], entity, action["payload"])

        async with conn.transaction():
            rows = await conn.fetch(
                "SELECT seq, entity_id, data FROM bulk_action_items "
                "WHERE action_id = $1 AND seq >= $2 AND seq < $3 AND status IS NULL "
                "ORDER BY seq FOR UPDATE SKIP LOCKED",
                action_id,
                lo,
                hi,
            )
            if not rows:
                return BatchResult()
            items = [Item(r["seq"], r["entity_id"], r["data"]) for r in rows]
            outcomes = await handler.process_batch(conn, ctx, items)
            if len(outcomes) != len(items):
                raise RuntimeError(f"{handler.type} returned {len(outcomes)} outcomes for {len(items)} items")
            snapshot = await _record_outcomes(conn, action_id, outcomes)

    if on_progress:
        await on_progress(snapshot)
    return BatchResult(processed=len(items))


async def fail_batch(pool: asyncpg.Pool, action_id: str, batch_no: int, reason: str) -> None:
    """Called after a batch has exhausted its retries: mark what is left as failed
    so the action can still complete and the logs explain why."""
    async with pool.acquire() as conn:
        size = await conn.fetchval("SELECT batch_size FROM bulk_actions WHERE id = $1", action_id)
        if size is None:
            return
        await _settle_remaining(conn, action_id, batch_no * size, (batch_no + 1) * size, "failed", reason)


async def _settle_remaining(
    conn: DbConn, action_id: str, lo: int, hi: int, status: str, reason: str
) -> dict[str, Any] | None:
    async with conn.transaction():
        seqs = await conn.fetch(
            "SELECT seq FROM bulk_action_items "
            "WHERE action_id = $1 AND seq >= $2 AND seq < $3 AND status IS NULL "
            "FOR UPDATE SKIP LOCKED",
            action_id,
            lo,
            hi,
        )
        if not seqs:
            return None
        return await _record_outcomes(
            conn,
            action_id,
            [Outcome(r["seq"], status, reason) for r in seqs],  # type: ignore[arg-type]
        )


async def _record_outcomes(conn: DbConn, action_id: str, outcomes: list[Outcome]) -> dict[str, Any]:
    seqs = [o.seq for o in outcomes]
    # The seq range is redundant but essential: a fresh action has no planner
    # statistics, and without it Postgres reads every item of the action per batch.
    await conn.execute(
        "UPDATE bulk_action_items AS i SET status = o.status, reason = o.reason, processed_at = now() "
        "FROM unnest($2::int[], $3::text[], $4::text[]) AS o(seq, status, reason) "
        "WHERE i.action_id = $1 AND i.seq = o.seq AND i.seq BETWEEN $5 AND $6",
        action_id,
        seqs,
        [o.status for o in outcomes],
        [o.reason for o in outcomes],
        min(seqs),
        max(seqs),
    )
    n_ok = sum(o.status == "success" for o in outcomes)
    n_fail = sum(o.status == "failed" for o in outcomes)
    n_skip = sum(o.status == "skipped" for o in outcomes)
    row = require_row(
        await conn.fetchrow(
            "UPDATE bulk_actions SET success_count = success_count + $2, "
            "failure_count = failure_count + $3, skipped_count = skipped_count + $4, updated_at = now() "
            "WHERE id = $1 RETURNING *",
            action_id,
            n_ok,
            n_fail,
            n_skip,
        ),
        "bulk action",
    )
    processed = row["success_count"] + row["failure_count"] + row["skipped_count"]
    if row["total"] is not None and processed >= row["total"] and row["status"] in ("running", "cancelled"):
        final = "completed" if row["status"] == "running" else "cancelled"
        done = await conn.fetchrow(
            "UPDATE bulk_actions SET status = $2, completed_at = now(), updated_at = now() "
            "WHERE id = $1 AND completed_at IS NULL RETURNING *",
            action_id,
            final,
        )
        row = dict(done) if done else row
    return row


# ------------------------------------------------------------ scheduling


async def claim_due_actions(pool: asyncpg.Pool, limit: int = 100) -> list[str]:
    """Move scheduled actions whose time has come to 'queued'. The row locks make
    sure that each one is claimed by a single worker."""
    rows = await pool.fetch(
        "UPDATE bulk_actions SET status = 'queued', updated_at = now() WHERE id IN ("
        "  SELECT id FROM bulk_actions WHERE status = 'scheduled' AND scheduled_at <= now() "
        "  ORDER BY scheduled_at LIMIT $1 FOR UPDATE SKIP LOCKED) RETURNING id",
        limit,
    )
    return [str(r["id"]) for r in rows]


# -------------------------------------------------------------- recovery


@dataclass
class Unfinished:
    action_id: str
    planned: bool


async def find_unfinished(conn: DbConn, stale_after_s: int) -> list[Unfinished]:
    """Actions that have not ended and have made no progress for a while."""
    rows = await conn.fetch(
        "SELECT id, total IS NOT NULL AS planned FROM bulk_actions "
        "WHERE (status IN ('queued', 'running') OR (status = 'cancelled' AND completed_at IS NULL)) "
        "AND updated_at <= now() - make_interval(secs => $1) ORDER BY created_at",
        stale_after_s,
    )
    return [Unfinished(str(r["id"]), r["planned"]) for r in rows]


async def unprocessed_batches(conn: DbConn, action_id: str) -> list[int]:
    rows = await conn.fetch(
        "SELECT DISTINCT i.seq / a.batch_size AS n FROM bulk_action_items i "
        "JOIN bulk_actions a ON a.id = i.action_id "
        "WHERE i.action_id = $1 AND i.status IS NULL ORDER BY n",
        action_id,
    )
    return [r["n"] for r in rows]
