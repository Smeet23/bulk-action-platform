"""scheduledAt: an action waits in Postgres and starts once, at its time."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from app.core import engine
from app.queues import Queues
from app.worker import reconcile, start_due_actions
from tests.conftest import wait_for_terminal


def at(**delta):
    return (datetime.now(UTC) + timedelta(**delta)).isoformat()


def body(ids, when, age=71):
    return {"target": {"ids": ids}, "payload": {"updates": {"age": age}}, "scheduledAt": when}


async def make_due(pool, action_id):
    await pool.execute(
        "UPDATE bulk_actions SET scheduled_at = now() - interval '1 second' WHERE id = $1", action_id
    )


async def status(client, action_id):
    return (await client.get(f"/bulk-actions/{action_id}")).json()["status"]


@pytest.fixture
async def recorded(monkeypatch):
    """Queues that only remember which actions were queued for planning."""
    queues, queued = Queues(), []

    async def record(action_id):
        queued.append(action_id)

    monkeypatch.setattr(queues, "enqueue_plan", record)
    monkeypatch.setattr(queues, "requeue_plan", record)
    yield queues, queued
    await queues.close()


async def test_runs_at_its_time_and_not_before(client_for, bulk_worker, account, pool):
    acc, ids = account
    client = await client_for(acc)
    r = await client.post("/bulk-actions", json=body(ids[:3], at(hours=1)))
    aid = r.json()["id"]
    assert (r.status_code, r.json()["status"]) == (202, "scheduled")
    assert r.json()["scheduledAt"] is not None and r.json()["startedAt"] is None

    await start_due_actions(pool, bulk_worker.queues)
    await reconcile(pool, bulk_worker.queues)  # recovery must not start it early either
    await asyncio.sleep(0.3)
    assert await status(client, aid) == "scheduled"
    listed = (await client.get("/bulk-actions", params={"status": "scheduled"})).json()["data"]
    assert [a["id"] for a in listed] == [aid]

    await make_due(pool, aid)
    await start_due_actions(pool, bulk_worker.queues)
    stats = await wait_for_terminal(client, aid, max_wait=5)
    assert (stats["status"], stats["successCount"]) == ("completed", 3)


async def test_many_workers_start_it_once(client_for, account, pool, recorded):
    acc, ids = account
    queues, queued = recorded
    client = await client_for(acc)
    aid = (await client.post("/bulk-actions", json=body(ids, at(hours=1)))).json()["id"]
    await make_due(pool, aid)
    await asyncio.gather(*[start_due_actions(pool, queues) for _ in range(5)])
    assert queued.count(aid) == 1


async def test_a_crash_while_starting_is_recovered(client_for, account, pool, recorded, monkeypatch):
    acc, ids = account
    queues, queued = recorded
    client = await client_for(acc)
    aid = (await client.post("/bulk-actions", json=body(ids, at(hours=1)))).json()["id"]
    await make_due(pool, aid)

    async def crash(action_id):
        raise ConnectionError("redis unavailable")

    with monkeypatch.context() as m:
        m.setattr(queues, "enqueue_plan", crash)
        with pytest.raises(ConnectionError):
            await start_due_actions(pool, queues)
    assert await status(client, aid) == "queued"
    await reconcile(pool, queues)
    assert aid in queued


async def test_cancelled_before_its_time_never_runs(client_for, account, pool, recorded):
    acc, ids = account
    queues, queued = recorded
    client = await client_for(acc)
    aid = (await client.post("/bulk-actions", json=body(ids, at(hours=1)))).json()["id"]
    r = await client.post(f"/bulk-actions/{aid}/cancel")
    assert (r.status_code, r.json()["status"]) == (200, "cancelled")
    assert r.json()["completedAt"] is not None
    await make_due(pool, aid)
    await start_due_actions(pool, queues)
    assert aid not in queued


async def test_a_filter_is_evaluated_when_it_starts(client_for, account, pool, recorded):
    acc, _ = account
    client = await client_for(acc)
    r = await client.post(
        "/bulk-actions",
        json={
            "target": {"filter": {"status": "lead"}},
            "payload": {"updates": {"age": 72}},
            "scheduledAt": at(hours=1),
        },
    )
    await pool.execute("UPDATE contacts SET status = 'lead' WHERE account_id = $1", acc)
    await make_due(pool, r.json()["id"])
    await start_due_actions(pool, recorded[0])
    plan = await engine.plan_action(pool, r.json()["id"])
    assert plan.total == 10  # only 5 were leads when it was created


async def test_csv_can_be_scheduled(client_for, account):
    acc, ids = account
    client = await client_for(acc)
    files = {"file": ("u.csv", f"id,age\n{ids[0]},73\n".encode(), "text/csv")}
    r = await client.post("/bulk-actions/csv", files=files, data={"scheduledAt": at(hours=1)})
    assert (r.status_code, r.json()["status"]) == (202, "scheduled")


@pytest.mark.parametrize("when", [at(minutes=-1), at(days=91), "2099-01-01T10:00:00", "tomorrow"])
async def test_bad_times_are_rejected(client_for, account, when):
    """Past, too far ahead, without a time zone, not a time."""
    acc, ids = account
    client = await client_for(acc)
    assert (await client.post("/bulk-actions", json=body(ids, when))).status_code == 422
    files = {"file": ("u.csv", f"id,age\n{ids[0]},73\n".encode(), "text/csv")}
    r = await client.post("/bulk-actions/csv", files=files, data={"scheduledAt": when})
    assert r.status_code == 422
    assert (await client.get("/bulk-actions")).json()["data"] == []


async def test_a_retry_after_the_start_time_still_finds_the_action(client_for, account):
    acc, ids = account
    client = await client_for(acc)
    request = body(ids, at(seconds=0.5))
    first = await client.post("/bulk-actions", json=request, headers={"Idempotency-Key": "k"})
    await asyncio.sleep(0.6)
    again = await client.post("/bulk-actions", json=request, headers={"Idempotency-Key": "k"})
    assert (first.status_code, again.status_code) == (202, 202), again.text
    assert again.json()["id"] == first.json()["id"]
