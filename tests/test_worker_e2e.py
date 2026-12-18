"""End to end through real BullMQ: API -> Redis -> worker -> Postgres -> API."""

import uuid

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


async def test_reconciler_recovers_action_whose_enqueue_was_lost(client_for, bulk_worker, account, pool):
    acc, ids = account
    client = await client_for(acc)
    action_id = uuid.uuid4()
    # Simulate: row committed, process died before the job reached Redis.
    await pool.execute(
        "INSERT INTO bulk_actions (id, account_id, entity_type, action_type, source, target, payload, "
        "status, batch_size) VALUES ($1,$2,'contact','bulk_update','ids',$3,$4,'queued',2)",
        action_id,
        acc,
        {"ids": ids[:2]},
        {"updates": {"age": 72}},
    )
    await reconcile(pool, bulk_worker.queues)
    stats = await wait_for_terminal(client, str(action_id))
    assert stats["status"] == "completed" and stats["successCount"] == 2
