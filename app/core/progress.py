"""Real-time progress over Redis pub/sub, consumed by the SSE endpoint.

Messages are an envelope {"type": "progress" | "throttled", "data": {...}}.
Pub/sub is fire-and-forget, so the SSE side treats it as a fast path and keeps
Postgres as the source of truth (initial snapshot + periodic re-poll).
"""

import json
from typing import Any

import redis.asyncio as aioredis

from app.core.views import stats_view
from app.queues import PROGRESS_CHANNEL

TERMINAL = ("completed", "failed", "cancelled")


def channel(action_id: str) -> str:
    return PROGRESS_CHANNEL.format(action_id=action_id)


def is_finished(stats: dict[str, Any]) -> bool:
    return stats["status"] in TERMINAL and stats["pending"] in (0, None)


_STAGE = {"scheduled": 0, "queued": 1, "running": 2, "cancelled": 3, "failed": 3, "completed": 3}


def position(stats: dict[str, Any]) -> tuple[int, int, bool]:
    """Orders two snapshots of one action. Updates to its row are serialised and
    neither its stage nor its processed count ever goes back, so a snapshot with a
    lower position is older, even if it arrived later."""
    return _STAGE[stats["status"]], stats["processed"], is_finished(stats)


async def publish(redis: aioredis.Redis, action_id: str, type_: str, data: dict[str, Any]) -> None:
    await redis.publish(channel(action_id), json.dumps({"type": type_, "data": data}))


async def publish_snapshot(redis: aioredis.Redis, snapshot: dict[str, Any]) -> None:
    await publish(redis, str(snapshot["id"]), "progress", stats_view(snapshot))
