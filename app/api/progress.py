"""SSE: GET /bulk-actions/{id}/progress streams live progress.

Events:
  progress   stats snapshot (same shape as /stats), at most every 250 ms
  throttled  a batch was parked by the account rate limiter
  done       final stats; the server then closes the stream
Comment lines (": ping") every 15 s keep proxies from closing idle streams.
"""

import json
import time
import uuid
from collections.abc import AsyncIterator
from typing import Any

import asyncpg
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import StreamingResponse

from app.api.deps import Account, Pool
from app.core.progress import channel, is_finished, position
from app.core.views import stats_view

router = APIRouter(prefix="/bulk-actions", tags=["bulk-actions"])

FLUSH_EVERY = 0.25
THROTTLE_EVERY = 2.0
REPOLL_AFTER = 5.0
HEARTBEAT_EVERY = 15.0


def sse(event: str, data: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


async def _stats(pool: asyncpg.Pool, account: str, action_id: uuid.UUID) -> dict[str, Any] | None:
    row = await pool.fetchrow(
        "SELECT * FROM bulk_actions WHERE id = $1 AND account_id = $2", action_id, account
    )
    return stats_view(dict(row)) if row else None


@router.get("/{action_id}/progress", summary="Live progress (Server-Sent Events)")
async def stream_progress(
    action_id: uuid.UUID, request: Request, account: Account, pool: Pool
) -> StreamingResponse:
    if await _stats(pool, account, action_id) is None:
        raise HTTPException(status_code=404, detail="bulk action not found")
    redis = request.app.state.redis

    async def events() -> AsyncIterator[str]:
        pubsub = redis.pubsub()
        # Subscribe BEFORE reading the snapshot so no update falls in the gap.
        await pubsub.subscribe(channel(str(action_id)))
        try:
            yield "retry: 2000\n\n"
            stats = await _stats(pool, account, action_id)
            if stats is None:
                return
            yield sse("progress", stats)
            if is_finished(stats):
                yield sse("done", stats)
                return

            latest: dict[str, Any] | None = None
            seen = position(stats)
            now = time.monotonic()
            last_flush = last_msg = last_beat = now
            last_throttle = 0.0
            while True:
                if await request.is_disconnected():
                    return
                incoming: dict[str, Any] | None = None
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=FLUSH_EVERY)
                now = time.monotonic()
                if msg is not None:
                    last_msg = now
                    env = json.loads(msg["data"])
                    if env["type"] == "progress":
                        incoming = env["data"]
                    elif env["type"] == "throttled" and now - last_throttle >= THROTTLE_EVERY:
                        last_throttle = now
                        yield sse("throttled", env["data"])
                elif now - last_msg >= REPOLL_AFTER:
                    # Safety net: pub/sub is fire-and-forget, Postgres is the truth.
                    last_msg = now
                    incoming = await _stats(pool, account, action_id)

                # Workers publish after committing, so an older snapshot can arrive last.
                if incoming is not None and position(incoming) >= seen:
                    latest, seen = incoming, position(incoming)

                if latest is not None and now - last_flush >= FLUSH_EVERY:
                    last_flush = last_beat = now
                    yield sse("progress", latest)
                    if is_finished(latest):
                        yield sse("done", latest)
                        return
                    latest = None
                elif now - last_beat >= HEARTBEAT_EVERY:
                    last_beat = now
                    yield ": ping\n\n"
        finally:
            await pubsub.unsubscribe()
            await pubsub.aclose()

    return StreamingResponse(
        events(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
