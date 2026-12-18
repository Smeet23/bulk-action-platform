import asyncio

from app.core import engine
from app.core.actions.base import Outcome


async def run_all(pool, action_id):
    plan = await engine.plan_action(pool, action_id)
    for n in range(plan.batches):
        await engine.run_batch(pool, action_id, n)
    return plan


async def action(pool, action_id):
    return await pool.fetchrow("SELECT * FROM bulk_actions WHERE id = $1", action_id)


async def test_filter_update_snapshots_targets(pool, account, make_action):
    acc, _ = account
    # Updating the field we filter on: a live keyset scan would lose rows;
    # the snapshot must not.
    aid = await make_action(
        acc, "filter", {"filter": {"status": "active"}}, {"updates": {"status": "inactive"}}
    )
    plan = await run_all(pool, aid)
    a = await action(pool, aid)
    assert plan.total == 5 and plan.batches == 2
    assert (a["status"], a["success_count"], a["failure_count"]) == ("completed", 5, 0)
    assert (
        await pool.fetchval(
            "SELECT count(*) FROM contacts WHERE account_id = $1 AND status = 'inactive'", acc
        )
        == 5
    )


async def test_batch_rerun_is_noop(pool, account, make_action):
    acc, ids = account
    aid = await make_action(acc, "ids", {"ids": ids[:3]}, {"updates": {"age": 50}})
    await run_all(pool, aid)
    again = await engine.run_batch(pool, aid, 0)  # duplicate delivery / retry
    a = await action(pool, aid)
    assert again.processed == 0
    assert a["success_count"] == 3 and a["total"] == 3


async def test_plan_rerun_is_noop(pool, account, make_action):
    acc, ids = account
    aid = await make_action(acc, "ids", {"ids": ids}, {"updates": {"age": 51}})
    first = await engine.plan_action(pool, aid)
    second = await engine.plan_action(pool, aid)
    assert first.total == second.total == 10
    assert await pool.fetchval("SELECT count(*) FROM bulk_action_items WHERE action_id = $1", aid) == 10


async def test_outcomes_not_found_other_account_and_unchanged(pool, account, make_action):
    acc, ids = account
    other = await pool.fetchval(
        "INSERT INTO contacts (account_id, name, email, age) "
        "VALUES ('acc_other', 'Other', $1 || '@example.com', 20) RETURNING id",
        acc,
    )
    targets = [ids[0], 999_999_999, other]
    await pool.execute("UPDATE contacts SET age = 77 WHERE id = $1", ids[1])
    aid = await make_action(acc, "ids", {"ids": [*targets, ids[1]]}, {"updates": {"age": 77}})
    await run_all(pool, aid)
    a = await action(pool, aid)
    logs = {
        r["entity_id"]: r
        for r in await pool.fetch(
            "SELECT entity_id, status, reason FROM bulk_action_items WHERE action_id = $1", aid
        )
    }
    assert logs[ids[0]]["status"] == "success"
    assert logs[999_999_999]["reason"] == "entity not found in account"
    # Another account's id looks exactly like one that does not exist.
    assert (logs[other]["status"], logs[other]["reason"]) == ("failed", "entity not found in account")
    assert await pool.fetchval("SELECT age FROM contacts WHERE id = $1", other) == 20
    assert logs[ids[1]]["status"] == "skipped"
    assert a["status"] == "completed"
    assert a["success_count"] + a["failure_count"] + a["skipped_count"] == a["total"]


async def test_csv_rows_conflict_isolated_and_merged(pool, account, make_action):
    acc, ids = account
    taken = await pool.fetchval("SELECT email FROM contacts WHERE id = $1", ids[5])
    items = [
        (ids[0], {"name": "Alice", "age": "33"}),  # string age coerced
        (ids[1], {"email": taken}),  # unique violation
        (ids[2], {"status": "nope"}),  # validation failure
        (ids[0], {"status": "customer"}),  # same entity again, merged
        (None, {"name": "No id"}),
    ]
    aid = await make_action(acc, "csv", {}, {}, batch_size=10, items=items)
    await run_all(pool, aid)
    rows = await pool.fetch(
        "SELECT seq, status, reason FROM bulk_action_items WHERE action_id = $1 ORDER BY seq", aid
    )
    assert [r["status"] for r in rows] == ["success", "failed", "failed", "success", "failed"]
    assert rows[1]["reason"].startswith("conflict")
    c = await pool.fetchrow("SELECT name, age, status FROM contacts WHERE id = $1", ids[0])
    assert (c["name"], c["age"], c["status"]) == ("Alice", 33, "customer")


async def test_cancel_skips_remaining(pool, account, make_action):
    acc, ids = account
    aid = await make_action(acc, "ids", {"ids": ids}, {"updates": {"age": 60}}, batch_size=4)
    plan = await engine.plan_action(pool, aid)
    await engine.run_batch(pool, aid, 0)
    await pool.execute("UPDATE bulk_actions SET status = 'cancelled' WHERE id = $1", aid)
    for n in range(1, plan.batches):
        await engine.run_batch(pool, aid, n)
    a = await action(pool, aid)
    assert (a["success_count"], a["skipped_count"]) == (4, 6)
    assert a["status"] == "cancelled" and a["completed_at"] is not None


async def test_concurrent_batches_complete_exactly_once(pool, account, make_action):
    acc, ids = account
    aid = await make_action(acc, "ids", {"ids": ids}, {"updates": {"age": 61}}, batch_size=1)
    plan = await engine.plan_action(pool, aid)
    # every batch twice, all at once: simulates duplicate delivery across workers
    await asyncio.gather(*[engine.run_batch(pool, aid, n) for n in range(plan.batches) for _ in (0, 1)])
    a = await action(pool, aid)
    assert a["success_count"] == 10 and a["status"] == "completed"


async def test_rate_gate_defers_batch(pool, account, make_action):
    acc, ids = account
    aid = await make_action(acc, "ids", {"ids": ids[:2]}, {"updates": {"age": 62}})
    await engine.plan_action(pool, aid)

    async def closed_gate(account_id, n):
        return 1500

    r = await engine.run_batch(pool, aid, 0, rate_gate=closed_gate)
    assert r.delay_ms == 1500 and r.processed == 0
    assert (await action(pool, aid))["success_count"] == 0


async def test_exhausted_batch_marks_failed(pool, account, make_action):
    acc, ids = account
    aid = await make_action(acc, "ids", {"ids": ids[:3]}, {"updates": {"age": 63}})
    await engine.plan_action(pool, aid)
    await engine.fail_batch(pool, aid, 0, "boom")
    a = await action(pool, aid)
    assert a["failure_count"] == 3 and a["status"] == "completed"


async def test_batch_cost_does_not_grow_with_the_size_of_the_action(pool, account, make_action):
    """A fresh action has no planner statistics. Recording a batch must still read
    only that batch, not every item of the action."""
    acc, _ = account
    aid = await make_action(acc, "filter", {}, {"updates": {"age": 64}}, batch_size=50)
    rows_read = (
        "SELECT coalesce(seq_tup_read, 0) + coalesce(idx_tup_fetch, 0) "
        "FROM pg_stat_xact_user_tables WHERE relname = 'bulk_action_items'"
    )
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(
            "INSERT INTO bulk_action_items (action_id, seq, entity_id) "
            "SELECT $1, g, g FROM generate_series(0, 49999) g",
            aid,
        )
        before = await conn.fetchval(rows_read)
        await engine._record_outcomes(conn, aid, [Outcome(n, "success") for n in range(100, 150)])
        assert await conn.fetchval(rows_read) - before <= 200
