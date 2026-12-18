"""End to end through real BullMQ: API -> Redis -> worker -> Postgres -> API."""

import asyncio

import asyncpg

from app.core import engine
from app.core.actions.bulk_update import BulkUpdateHandler
from app.worker import reconcile
from tests.conftest import wait_for_terminal


async def logs(client, action_id, **params):
    out, cursor = [], None
    while True:
        p = {"limit": 3, **params, **({"cursor": cursor} if cursor else {})}
        page = (await client.get(f"/bulk-actions/{action_id}/logs", params=p)).json()
        out += page["data"]
        cursor = page["nextCursor"]
        if not cursor:
            return out


async def test_ids_action_end_to_end_with_log_pagination(client_for, bulk_worker, account):
    acc, ids = account
    client = await client_for(acc)
    r = await client.post(
        "/bulk-actions",
        json={
            "target": {"ids": [*ids, 987_654_321]},
            "payload": {"updates": {"status": "churned"}},
            "batchSize": 4,
        },
    )
    stats = await wait_for_terminal(client, r.json()["id"])
    assert stats["status"] == "completed"
    assert (stats["total"], stats["successCount"], stats["failureCount"]) == (11, 10, 1)

    all_logs = await logs(client, r.json()["id"])
    assert [x["seq"] for x in all_logs] == list(range(11))  # paginated, ordered, complete
    failed = await logs(client, r.json()["id"], status="failed")
    assert [x["entityId"] for x in failed] == [987_654_321]
    one = await logs(client, r.json()["id"], entityId=ids[0])
    assert len(one) == 1 and one[0]["status"] == "success"

    contact = (await client.get(f"/entities/contact/{ids[0]}")).json()
    assert contact["status"] == "churned"


async def test_csv_end_to_end(client_for, bulk_worker, account):
    acc, ids = account
    client = await client_for(acc)
    content = f"id,age,status\n{ids[0]},41,customer\n{ids[1]},abc,\n"
    r = await client.post(
        "/bulk-actions/csv",
        data={"batchSize": "1"},
        files={"file": ("u.csv", content.encode(), "text/csv")},
    )
    stats = await wait_for_terminal(client, r.json()["id"])
    assert (stats["successCount"], stats["failureCount"]) == (1, 1)


async def test_rate_limited_batch_waits_then_completes(client_for, bulk_worker, account, pool):
    acc, ids = account
    client = await client_for(acc)
    calls = []

    async def gate(account_id, n):
        if account_id != acc:
            return 0
        calls.append(n)
        return 300 if len(calls) == 1 else 0  # deny once, then allow

    bulk_worker.rate_gate = gate
    try:
        r = await client.post(
            "/bulk-actions",
            json={
                "target": {"ids": ids[:3]},
                "payload": {"updates": {"age": 70}},
            },
        )
        stats = await wait_for_terminal(client, r.json()["id"])
    finally:
        bulk_worker.rate_gate = None
    assert stats["status"] == "completed" and stats["successCount"] == 3
    assert len(calls) == 2  # parked via moveToDelayed, not failed, then re-run


async def test_failing_batch_retries_then_marks_items_failed(client_for, bulk_worker, account, monkeypatch):
    acc, ids = account
    client = await client_for(acc)
    attempts = []

    async def boom(self, conn, ctx, items):
        if ctx.account_id == acc:
            attempts.append(len(items))
        raise RuntimeError("downstream exploded")

    monkeypatch.setattr(BulkUpdateHandler, "process_batch", boom)
    r = await client.post(
        "/bulk-actions",
        json={
            "target": {"ids": ids[:2]},
            "payload": {"updates": {"age": 71}},
        },
    )
    stats = await wait_for_terminal(client, r.json()["id"], max_wait=30)
    assert len(attempts) == 3  # batch_attempts, with backoff between
    assert stats["status"] == "completed" and stats["failureCount"] == 2
    failed = await logs(client, r.json()["id"], status="failed")
    assert all("after 3 attempts" in x["reason"] for x in failed)
    # Logs are customer-facing: internal exception text stays in the server log.
    assert not any("downstream exploded" in x["reason"] for x in failed)


async def test_reconciler_recovers_action_whose_enqueue_was_lost(
    client_for, bulk_worker, account, pool, make_action
):
    acc, ids = account
    # Simulate: row committed, process died before the job reached Redis.
    aid = await make_action(acc, "ids", {"ids": ids[:2]}, {"updates": {"age": 72}}, batch_size=2)
    await reconcile(pool, bulk_worker.queues)
    stats = await wait_for_terminal(await client_for(acc), aid)
    assert stats["status"] == "completed" and stats["successCount"] == 2


async def test_all_true_targets_every_record_of_the_account_only(client_for, bulk_worker, account, pool):
    acc, ids = account
    client = await client_for(acc)
    others = "SELECT count(*) FROM contacts WHERE account_id <> $1 AND age = 99"
    before = await pool.fetchval(others, acc)
    r = await client.post(
        "/bulk-actions", json={"target": {"all": True}, "payload": {"updates": {"age": 99}}}
    )
    assert r.status_code == 202, r.text
    stats = await wait_for_terminal(client, r.json()["id"])
    assert (stats["total"], stats["successCount"]) == (len(ids), len(ids))
    assert await pool.fetchval(others, acc) == before


async def test_planning_failure_ends_the_action_as_failed(client_for, bulk_worker, account, monkeypatch):
    acc, ids = account
    client = await client_for(acc)
    calls = []

    async def boom(pool, action_id):
        calls.append(action_id)
        raise RuntimeError("secret internals")

    monkeypatch.setattr(engine, "plan_action", boom)
    r = await client.post("/bulk-actions", json={"target": {"ids": ids}, "payload": {"updates": {"age": 73}}})
    stats = await wait_for_terminal(client, r.json()["id"], max_wait=8)
    assert stats["status"] == "failed" and calls.count(r.json()["id"]) == 3
    action = (await client.get(f"/bulk-actions/{r.json()['id']}")).json()
    assert action["completedAt"] is not None
    assert "planning failed" in action["error"] and "secret internals" not in action["error"]


async def test_deadlock_retries_the_batch_instead_of_failing_entities(
    client_for, bulk_worker, account, monkeypatch
):
    acc, ids = account
    client = await client_for(acc)
    real_process, real_apply, attempts = BulkUpdateHandler.process_batch, BulkUpdateHandler._apply, []

    async def count_attempts(self, conn, ctx, items):
        if ctx.account_id == acc:
            attempts.append(len(items))
        return await real_process(self, conn, ctx, items)

    async def deadlock_on_first_attempt(self, conn, ctx, changes):
        if len(attempts) == 1:
            raise asyncpg.DeadlockDetectedError("deadlock detected")
        await real_apply(self, conn, ctx, changes)

    monkeypatch.setattr(BulkUpdateHandler, "process_batch", count_attempts)
    monkeypatch.setattr(BulkUpdateHandler, "_apply", deadlock_on_first_attempt)
    r = await client.post("/bulk-actions", json={"target": {"ids": ids}, "payload": {"updates": {"age": 74}}})
    stats = await wait_for_terminal(client, r.json()["id"])
    assert (stats["successCount"], stats["failureCount"]) == (len(ids), 0)
    assert len(attempts) == 2


async def test_cancel_while_running_keeps_finished_work_and_skips_the_rest(
    client_for, bulk_worker, account, pool, monkeypatch
):
    acc, ids = account
    client = await client_for(acc)
    in_flight, release = asyncio.Event(), asyncio.Event()
    real = BulkUpdateHandler.process_batch

    async def hold(self, conn, ctx, items):
        if ctx.account_id == acc:
            in_flight.set()
            await release.wait()
        return await real(self, conn, ctx, items)

    async def one_at_a_time(account_id, n):
        return 100 if account_id == acc and in_flight.is_set() and not release.is_set() else 0

    monkeypatch.setattr(BulkUpdateHandler, "process_batch", hold)
    monkeypatch.setattr(bulk_worker, "rate_gate", one_at_a_time)
    r = await client.post(
        "/bulk-actions",
        json={"target": {"ids": ids}, "payload": {"updates": {"age": 75}}, "batchSize": 2},
    )
    action_id = r.json()["id"]
    await asyncio.wait_for(in_flight.wait(), 5)
    cancel = asyncio.create_task(client.post(f"/bulk-actions/{action_id}/cancel"))
    await asyncio.sleep(0.1)
    release.set()
    assert (await cancel).status_code == 200
    stats = await wait_for_terminal(client, action_id)
    assert stats["status"] == "cancelled" and stats["pending"] == 0
    assert stats["successCount"] >= 2  # the batch in flight was not thrown away
    assert stats["successCount"] + stats["skippedCount"] == len(ids)
    # The log matches what really happened to the contacts.
    changed = await pool.fetchval("SELECT count(*) FROM contacts WHERE account_id = $1 AND age = 75", acc)
    assert changed == stats["successCount"]


async def test_overlapping_actions_in_opposite_order_both_finish(client_for, bulk_worker, account, pool):
    acc, ids = account
    client = await client_for(acc)

    async def start(order, age):
        r = await client.post(
            "/bulk-actions", json={"target": {"ids": order}, "payload": {"updates": {"age": age}}}
        )
        return r.json()["id"]

    actions = await asyncio.gather(*[start(ids if n % 2 else ids[::-1], 100 + n) for n in range(8)])
    for action_id in actions:
        stats = await wait_for_terminal(client, action_id)
        assert (stats["status"], stats["successCount"]) == ("completed", len(ids))
    # Whichever ran last won for every contact: no mix of two actions.
    assert len(await pool.fetch("SELECT DISTINCT age FROM contacts WHERE account_id = $1", acc)) == 1
