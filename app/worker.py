"""Worker process: consumes the plan and batch queues.

Scale out by running more of these (`docker compose up --scale worker=N`).
Workers share nothing but Postgres and Redis, so any worker can run any batch.
"""

import asyncio
import logging
import signal
import time

import asyncpg
from bullmq import DelayedError, Job, Worker

from app.config import get_settings
from app.core import engine
from app.db import create_pool, run_migrations
from app.queues import BATCH_QUEUE, PLAN_QUEUE, Queues

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("worker")


class BulkWorker:
    def __init__(self, pool: asyncpg.Pool, queues: Queues) -> None:
        self.pool = pool
        self.queues = queues
        self.rate_gate: engine.RateGate | None = None
        self.on_progress: engine.ProgressHook | None = None

    async def process_plan(self, job: Job, token: str):
        action_id = job.data["actionId"]
        plan = await engine.plan_action(self.pool, action_id)
        if plan is None:
            return {"skipped": True}
        await self.queues.enqueue_batches(action_id, plan.batches)
        log.info("planned action %s: %d items in %d batches", action_id, plan.total, plan.batches)
        return {"total": plan.total, "batches": plan.batches}

    async def process_batch(self, job: Job, token: str):
        action_id, batch_no = job.data["actionId"], job.data["batchNo"]
        try:
            result = await engine.run_batch(
                self.pool, action_id, batch_no,
                rate_gate=self.rate_gate, on_progress=self.on_progress,
            )
        except Exception as e:
            # attemptsMade counts finished attempts; this one is not counted yet.
            if job.attemptsMade + 1 >= job.attempts:
                log.exception("batch %s/%s failed permanently", action_id, batch_no)
                await engine.fail_batch(
                    self.pool, action_id, batch_no, f"batch failed after {job.attempts} attempts: {e}"
                )
            raise
        if result.delay_ms > 0:
            # Over the account's rate limit: park the job until tokens refill.
            # moveToDelayed skips the attempt counter, so waiting is not a failure.
            await job.moveToDelayed(int(time.time() * 1000) + result.delay_ms, token)
            raise DelayedError()
        if result.processed:
            log.info("batch %s/%d: %d entities", action_id[:8], batch_no, result.processed)
        return {"processed": result.processed}


async def reconcile(pool: asyncpg.Pool, queues: Queues) -> None:
    """Re-enqueue planning for unfinished actions. Safe to run any time: the plan
    job id is deterministic and planning/batches are idempotent. Covers the gap
    where an action row was committed but enqueueing failed, or Redis lost data."""
    rows = await pool.fetch(
        "SELECT id FROM bulk_actions WHERE status IN ('queued', 'running') "
        "OR (status = 'cancelled' AND completed_at IS NULL)"
    )
    for r in rows:
        await queues.enqueue_plan(str(r["id"]))
    if rows:
        log.info("reconciled %d unfinished actions", len(rows))


async def main() -> None:
    s = get_settings()
    pool = await create_pool()
    await run_migrations(pool)
    queues = Queues()
    bw = BulkWorker(pool, queues)
    await reconcile(pool, queues)

    plan_worker = Worker(PLAN_QUEUE, bw.process_plan, {"connection": s.redis_url, "concurrency": s.planner_concurrency})
    batch_worker = Worker(BATCH_QUEUE, bw.process_batch, {"connection": s.redis_url, "concurrency": s.batch_concurrency})
    log.info("worker started (batch concurrency=%d)", s.batch_concurrency)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()

    log.info("shutting down: finishing in-flight jobs")
    await asyncio.gather(plan_worker.close(), batch_worker.close())
    await queues.close()
    await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
