"""Worker process: consumes the plan and batch queues.

Scale out by running more of these (`docker compose up --scale worker=N`).
Workers share nothing but Postgres and Redis, so any worker can run any batch.
"""

import asyncio
import logging
import signal
import time
from typing import Any

import asyncpg
import redis.asyncio as aioredis
from bullmq import DelayedError, Job, Worker

from app.config import get_settings
from app.core import engine, progress
from app.core.rate_limiter import SlidingWindowRateLimiter
from app.db import create_pool, run_migrations
from app.queues import BATCH_QUEUE, PLAN_QUEUE, Queues

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("worker")
_RECONCILE_LOCK = 724_002  # advisory lock key: one reconciler at a time


class BulkWorker:
    def __init__(self, pool: asyncpg.Pool, queues: Queues, redis: aioredis.Redis | None = None) -> None:
        self.pool = pool
        self.queues = queues
        self.redis = redis
        self.rate_gate: engine.RateGate | None = None
        self.on_progress: engine.ProgressHook | None = None
        if redis is not None:
            self.on_progress = lambda snap: progress.publish_snapshot(redis, snap)

    async def _publish_current(self, action_id: str) -> None:
        if self.redis is None:
            return
        row = await self.pool.fetchrow("SELECT * FROM bulk_actions WHERE id = $1", action_id)
        if row:
            await progress.publish_snapshot(self.redis, dict(row))

    async def process_plan(self, job: Job, token: str) -> dict[str, Any]:
        action_id = job.data["actionId"]
        try:
            plan = await engine.plan_action(self.pool, action_id)
        except Exception:
            if job.attemptsMade + 1 >= job.attempts:
                log.exception("planning %s failed permanently", action_id)
                await engine.fail_unplanned_action(
                    self.pool, action_id, f"planning failed after {job.attempts} attempts: internal error"
                )
                await self._publish_current(action_id)
            raise
        if plan is None:
            return {"skipped": True}
        await self.queues.enqueue_batches(action_id, range(plan.batches))
        await self._publish_current(action_id)  # queued -> running (total now known)
        log.info("planned action %s: %d items in %d batches", action_id, plan.total, plan.batches)
        return {"total": plan.total, "batches": plan.batches}

    async def process_batch(self, job: Job, token: str) -> dict[str, Any]:
        action_id, batch_no = job.data["actionId"], job.data["batchNo"]
        try:
            result = await engine.run_batch(
                self.pool,
                action_id,
                batch_no,
                rate_gate=self.rate_gate,
                on_progress=self.on_progress,
            )
        except Exception:
            # attemptsMade counts finished attempts; this one is not counted yet.
            if job.attemptsMade + 1 >= job.attempts:
                log.exception("batch %s/%s failed permanently", action_id, batch_no)
                await engine.fail_batch(
                    self.pool,
                    action_id,
                    batch_no,
                    f"batch failed after {job.attempts} attempts: internal error",
                )
            raise
        if result.delay_ms > 0:
            # Over the account's rate limit: park the job until tokens refill.
            # moveToDelayed skips the attempt counter, so waiting is not a failure.
            await job.moveToDelayed(int(time.time() * 1000) + result.delay_ms, token)
            if self.redis is not None:
                await progress.publish(
                    self.redis, action_id, "throttled", {"batchNo": batch_no, "retryInMs": result.delay_ms}
                )
            raise DelayedError()
        if result.processed:
            log.info("batch %s/%d: %d entities", action_id[:8], batch_no, result.processed)
        return {"processed": result.processed}


async def reconcile(pool: asyncpg.Pool, queues: Queues, stale_after_s: int = 0) -> None:
    """Give every unfinished action back the jobs it needs. Postgres decides what is
    missing; the queue is only asked which jobs are still alive. Covers an enqueue
    that never happened, lost Redis data, and jobs BullMQ failed on its own (a
    worker that died twice on the same batch) without our handler running."""
    async with pool.acquire() as conn:
        if not await conn.fetchval("SELECT pg_try_advisory_lock($1)", _RECONCILE_LOCK):
            return  # another worker is on it
        try:
            for action in await engine.find_unfinished(conn, stale_after_s):
                if not action.planned:
                    await queues.requeue_plan(action.action_id)
                    continue
                batches = await engine.unprocessed_batches(conn, action.action_id)
                if n := await queues.requeue_batches(action.action_id, batches):
                    log.warning("action %s: requeued %d lost batches", action.action_id, n)
        finally:
            await conn.execute("SELECT pg_advisory_unlock($1)", _RECONCILE_LOCK)


async def start_due_actions(pool: asyncpg.Pool, queues: Queues) -> None:
    """If a worker dies between claiming and queueing, the action is 'queued' without
    a job, which is exactly what reconcile() repairs."""
    for action_id in await engine.claim_due_actions(pool):
        await queues.enqueue_plan(action_id)
        log.info("started scheduled action %s", action_id)


async def schedule_forever(pool: asyncpg.Pool, queues: Queues, interval_s: int) -> None:
    while True:
        try:
            await start_due_actions(pool, queues)
        except Exception:
            log.exception("starting scheduled actions failed; next try in %ds", interval_s)
        await asyncio.sleep(interval_s)


async def reconcile_forever(pool: asyncpg.Pool, queues: Queues, interval_s: int) -> None:
    stale_after_s = 0  # on startup look at everything, then only at actions that stopped moving
    while True:
        try:
            await reconcile(pool, queues, stale_after_s)
        except Exception:
            log.exception("reconcile failed; next try in %ds", interval_s)
        stale_after_s = interval_s
        await asyncio.sleep(interval_s)


async def main() -> None:
    s = get_settings()
    pool = await create_pool()
    await run_migrations(pool)
    queues = Queues()
    redis = aioredis.from_url(s.redis_url, decode_responses=True)
    bw = BulkWorker(pool, queues, redis)
    if s.rate_limit_enabled:
        bw.rate_gate = SlidingWindowRateLimiter(redis, s).acquire
    loops = [
        asyncio.create_task(reconcile_forever(pool, queues, s.reconcile_interval_s)),
        asyncio.create_task(schedule_forever(pool, queues, s.schedule_poll_s)),
    ]

    plan_worker = Worker(
        PLAN_QUEUE, bw.process_plan, {"connection": s.redis_url, "concurrency": s.planner_concurrency}
    )
    batch_worker = Worker(
        BATCH_QUEUE, bw.process_batch, {"connection": s.redis_url, "concurrency": s.batch_concurrency}
    )
    log.info(
        "worker started (batch concurrency=%d, rate limit %s)",
        s.batch_concurrency,
        f"{s.rate_limit_per_minute}/window" if s.rate_limit_enabled else "off",
    )

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()

    log.info("shutting down: finishing in-flight jobs")
    for task in loops:
        task.cancel()
    await asyncio.gather(*loops, return_exceptions=True)
    await asyncio.gather(plan_worker.close(), batch_worker.close())
    await queues.close()
    await redis.aclose()
    await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
