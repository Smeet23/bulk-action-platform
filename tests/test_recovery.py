"""An action must always reach an end, whatever was lost on the way."""

import asyncio

import pytest

from app.config import get_settings
from app.core import engine
from app.queues import Queues, batch_job_id, plan_job_id
from app.worker import reconcile
from tests.conftest import wait_for_terminal


async def outage(*args, **kwargs):
    raise ConnectionError("database unavailable")


async def wait_for_failed_job(queue, job_id):
    async with asyncio.timeout(10):
        while await queue.getJobState(job_id) != "failed":  # noqa: ASYNC110 (state lives in Redis)
            await asyncio.sleep(0.05)


@pytest.fixture
def one_attempt(monkeypatch):
    monkeypatch.setitem(get_settings().__dict__, "batch_attempts", 1)


async def test_reconciler_replaces_a_dead_batch_job(
    client_for, bulk_worker, account, pool, make_action, monkeypatch, one_attempt
):
    acc, ids = account
    aid = await make_action(acc, "ids", {"ids": ids[:3]}, {"updates": {"age": 81}}, batch_size=3)
    with monkeypatch.context() as m:
        m.setattr(engine, "run_batch", outage)
        m.setattr(engine, "fail_batch", outage)  # recording the failure needs the database too
        await bulk_worker.queues.enqueue_plan(aid)
        await wait_for_failed_job(bulk_worker.queues.batch, batch_job_id(aid, 0))
    await reconcile(pool, bulk_worker.queues)
    stats = await wait_for_terminal(await client_for(acc), aid, max_wait=5)
    assert (stats["status"], stats["successCount"]) == ("completed", 3)


async def test_reconciler_replaces_a_dead_plan_job(
    client_for, bulk_worker, account, pool, make_action, monkeypatch
):
    acc, ids = account
    aid = await make_action(acc, "ids", {"ids": ids[:3]}, {"updates": {"age": 82}})
    with monkeypatch.context() as m:
        m.setattr(engine, "plan_action", outage)
        m.setattr(engine, "fail_unplanned_action", outage)
        await bulk_worker.queues.enqueue_plan(aid)
        await wait_for_failed_job(bulk_worker.queues.plan, plan_job_id(aid))
    await reconcile(pool, bulk_worker.queues)
    stats = await wait_for_terminal(await client_for(acc), aid, max_wait=5)
    assert (stats["status"], stats["successCount"]) == ("completed", 3)


async def test_reconciler_finishes_a_cancelled_action_whose_jobs_were_lost(
    client_for, bulk_worker, account, pool, make_action
):
    acc, ids = account
    aid = await make_action(acc, "ids", {"ids": ids}, {"updates": {"age": 83}})
    await engine.plan_action(pool, aid)
    await pool.execute("UPDATE bulk_actions SET status = 'cancelled' WHERE id = $1", aid)
    await reconcile(pool, bulk_worker.queues)
    stats = await wait_for_terminal(await client_for(acc), aid, max_wait=5)
    assert (stats["status"], stats["skippedCount"], stats["pending"]) == ("cancelled", len(ids), 0)


async def test_reconciler_only_queues_batches_with_work_left(account, pool, make_action, monkeypatch):
    acc, ids = account
    aid = await make_action(acc, "ids", {"ids": ids}, {"updates": {"age": 84}}, batch_size=4)
    await engine.plan_action(pool, aid)
    await engine.run_batch(pool, aid, 1)
    queues, queued = Queues(), []

    async def record(action_id, batch_nos):
        queued.extend((action_id, n) for n in batch_nos)

    monkeypatch.setattr(queues, "enqueue_batches", record)
    await reconcile(pool, queues)
    await queues.close()
    assert [n for a, n in queued if a == aid] == [0, 2]


async def test_reconciler_leaves_recently_active_actions_alone(account, pool, make_action, monkeypatch):
    acc, ids = account
    aid = await make_action(acc, "ids", {"ids": ids}, {"updates": {"age": 85}})
    await engine.plan_action(pool, aid)
    queues, queued = Queues(), []

    async def record(action_id, batch_nos):
        queued.append(action_id)

    monkeypatch.setattr(queues, "enqueue_batches", record)
    await reconcile(pool, queues, stale_after_s=60)
    await queues.close()
    assert aid not in queued
    await pool.execute("DELETE FROM bulk_actions WHERE id = $1", aid)


async def test_tiny_batches_cannot_flood_the_queue(account, pool, make_action, monkeypatch):
    monkeypatch.setitem(get_settings().__dict__, "max_batches_per_action", 4)
    acc, ids = account
    aid = await make_action(acc, "ids", {"ids": ids}, {"updates": {"age": 86}}, batch_size=1)
    plan = await engine.plan_action(pool, aid)
    assert plan is not None and plan.batches <= 4
    for n in range(plan.batches):
        await engine.run_batch(pool, aid, n)
    row = await pool.fetchrow("SELECT status, success_count FROM bulk_actions WHERE id = $1", aid)
    assert (row["status"], row["success_count"]) == ("completed", len(ids))
