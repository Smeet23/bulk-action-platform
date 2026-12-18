"""One place that turns a bulk_actions row into API JSON (detail, stats, SSE)."""

from datetime import UTC, datetime
from typing import Any


def _iso(v: datetime | None) -> str | None:
    return v.isoformat() if v else None


def stats_view(row: dict[str, Any]) -> dict[str, Any]:
    total = row["total"]
    ok, fail, skip = row["success_count"], row["failure_count"], row["skipped_count"]
    processed = ok + fail + skip
    started, completed = row["started_at"], row["completed_at"]

    elapsed = None
    per_minute = None
    eta = None
    if started:
        end = completed or datetime.now(UTC)
        elapsed = max((end - started).total_seconds(), 0.001)
        per_minute = round(processed / elapsed * 60)
        if total and not completed and processed:
            eta = round((total - processed) / (processed / elapsed), 1)

    return {
        "actionId": str(row["id"]),
        "status": row["status"],
        "total": total,
        "processed": processed,
        "pending": (total - processed) if total is not None else None,
        "successCount": ok,
        "failureCount": fail,
        "skippedCount": skip,
        "progressPercent": round(processed / total * 100, 2) if total else (100.0 if total == 0 else 0.0),
        "elapsedSeconds": round(elapsed, 2) if elapsed is not None else None,
        "entitiesPerMinute": per_minute,
        "etaSeconds": eta,
    }


def action_view(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(row["id"]),
        "accountId": row["account_id"],
        "entityType": row["entity_type"],
        "actionType": row["action_type"],
        "source": row["source"],
        "target": row["target"],
        "payload": row["payload"],
        "dedupeBy": row["dedupe_by"],
        "status": row["status"],
        "batchSize": row["batch_size"],
        "error": row["error"],
        "createdAt": _iso(row["created_at"]),
        "scheduledAt": _iso(row["scheduled_at"]),
        "startedAt": _iso(row["started_at"]),
        "completedAt": _iso(row["completed_at"]),
        "stats": stats_view(row),
    }


def item_view(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "seq": row["seq"],
        "entityId": row["entity_id"],
        "status": row["status"],
        "reason": row["reason"],
        "data": row["data"],
        "processedAt": _iso(row["processed_at"]),
    }
