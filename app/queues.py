"""Queue names and enqueue helpers.

Two queues so planning never waits behind thousands of batch jobs:
  - bulk-plan:  one job per action; snapshots targets and fans out batches
  - bulk-batch: one job per batch of items
"""

from collections.abc import Sequence

from bullmq import Queue

from app.config import get_settings

PLAN_QUEUE = "bulk-plan"
BATCH_QUEUE = "bulk-batch"
PROGRESS_CHANNEL = "bulk:progress:{action_id}"


def plan_job_id(action_id: str) -> str:
    return f"plan-{action_id}"


def batch_job_id(action_id: str, batch_no: int) -> str:
    # Deterministic id: re-enqueueing the same batch is a no-op in BullMQ.
    return f"batch-{action_id}-{batch_no}"


class Queues:
    def __init__(self) -> None:
        url = get_settings().redis_url
        self.plan = Queue(PLAN_QUEUE, {"connection": url})
        self.batch = Queue(BATCH_QUEUE, {"connection": url})

    async def enqueue_plan(self, action_id: str) -> None:
        await self.plan.add(
            "plan",
            {"actionId": action_id},
            {
                "jobId": plan_job_id(action_id),
                "attempts": 3,
                "backoff": {"type": "exponential", "delay": 1000},
                "removeOnComplete": 1000,
                "removeOnFail": 5000,
            },
        )

    async def enqueue_batches(self, action_id: str, batch_nos: Sequence[int], chunk: int = 500) -> None:
        s = get_settings()
        opts = {
            "attempts": s.batch_attempts,
            "backoff": {"type": "exponential", "delay": 1000},
            "removeOnComplete": 10_000,
            "removeOnFail": 10_000,
        }
        for start in range(0, len(batch_nos), chunk):
            jobs = [
                {
                    "name": "batch",
                    "data": {"actionId": action_id, "batchNo": n},
                    "opts": {**opts, "jobId": batch_job_id(action_id, n)},
                }
                for n in batch_nos[start : start + chunk]
            ]
            await self.batch.addBulk(jobs)

    async def requeue_plan(self, action_id: str) -> None:
        if await self._clear_if_dead(self.plan, plan_job_id(action_id)):
            await self.enqueue_plan(action_id)

    async def requeue_batches(self, action_id: str, batch_nos: Sequence[int]) -> int:
        """Queue the batches that have no live job. Returns how many were queued."""
        lost = [n for n in batch_nos if await self._clear_if_dead(self.batch, batch_job_id(action_id, n))]
        await self.enqueue_batches(action_id, lost)
        return len(lost)

    @staticmethod
    async def _clear_if_dead(queue: Queue, job_id: str) -> bool:
        """True if the id is free to use. Adding an id that still exists is silently
        ignored by BullMQ, so a finished or failed job has to be removed first."""
        state = await queue.getJobState(job_id)
        if state in ("completed", "failed"):
            job = await queue.getJob(job_id)
            if job is not None:
                await job.remove()
            return True
        return state == "unknown"

    async def close(self) -> None:
        await self.plan.close()
        await self.batch.close()
