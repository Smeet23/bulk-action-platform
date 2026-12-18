"""dedupeBy: within one action, only the first record with a given email is processed."""

import uuid

from app.core import engine


def csv_file(text):
    return {"file": ("u.csv", text.encode(), "text/csv")}


async def run(client, pool, response):
    assert response.status_code == 202, response.text
    aid = response.json()["id"]
    plan = await engine.plan_action(pool, aid)
    for n in range(plan.batches):
        await engine.run_batch(pool, aid, n)
    stats = (await client.get(f"/bulk-actions/{aid}/stats")).json()
    logs = (await client.get(f"/bulk-actions/{aid}/logs")).json()["data"]
    assert stats["successCount"] + stats["failureCount"] + stats["skippedCount"] == stats["total"]
    return stats, logs


async def test_csv_rows_with_a_repeated_email_are_skipped(client_for, pool, account):
    acc, ids = account
    client = await client_for(acc)
    tag = uuid.uuid4().hex[:8]
    # Batches of 1: the duplicates land in different batches. Case and spaces do not matter.
    text = f"id,email\n{ids[0]},New.{tag}@example.com\n{ids[1]},other.{tag}@example.com\n"
    text += f'{ids[2]},"  new.{tag}@EXAMPLE.com "\n'
    r = await client.post(
        "/bulk-actions/csv", files=csv_file(text), data={"dedupeBy": "email", "batchSize": "1"}
    )
    assert r.json()["dedupeBy"] == "email"
    stats, logs = await run(client, pool, r)
    assert (stats["status"], stats["successCount"], stats["skippedCount"]) == ("completed", 2, 1)
    assert (logs[2]["status"], logs[2]["reason"]) == ("skipped", "duplicate email, first seen at seq 0")
    assert logs[2]["processedAt"] is not None
    untouched = await pool.fetchval("SELECT email FROM contacts WHERE id = $1", ids[2])
    assert untouched == f"p3.{acc}@example.com"


async def test_rows_without_an_email_use_the_contacts_own(client_for, pool, account):
    acc, ids = account
    client = await client_for(acc)
    text = f"id,age\n{ids[0]},61\n{ids[1]},62\n{ids[0]},63\n"
    _, logs = await run(
        client,
        pool,
        await client.post("/bulk-actions/csv", files=csv_file(text), data={"dedupeBy": "email"}),
    )
    assert [x["status"] for x in logs] == ["success", "success", "skipped"]
    assert await pool.fetchval("SELECT age FROM contacts WHERE id = $1", ids[0]) == 61


async def test_a_row_for_a_missing_contact_does_not_hide_a_valid_one(client_for, pool, account):
    acc, ids = account
    client = await client_for(acc)
    email = f"{uuid.uuid4().hex[:8]}@example.com"
    text = f"id,email\n999999999,{email}\nabc,{email}\n{ids[0]},{email}\n"
    _, logs = await run(
        client,
        pool,
        await client.post("/bulk-actions/csv", files=csv_file(text), data={"dedupeBy": "email"}),
    )
    assert [x["status"] for x in logs] == ["failed", "failed", "success"]


async def test_ids_are_deduplicated_and_replanning_changes_nothing(client_for, pool, account):
    acc, ids = account
    client = await client_for(acc)
    r = await client.post(
        "/bulk-actions",
        json={
            "target": {"ids": [ids[0], ids[1], ids[0], ids[0]]},
            "payload": {"updates": {"age": 64}},
            "dedupeBy": "email",
        },
    )
    await engine.plan_action(pool, r.json()["id"])
    stats, logs = await run(client, pool, r)  # plans a second time
    assert (stats["total"], stats["successCount"], stats["skippedCount"]) == (4, 2, 2)
    assert [x["reason"] for x in logs][2:] == ["duplicate email, first seen at seq 0"] * 2


async def test_without_dedupe_by_nothing_is_skipped_as_a_duplicate(client_for, pool, account):
    acc, ids = account
    client = await client_for(acc)
    r = await client.post(
        "/bulk-actions",
        json={"target": {"ids": [ids[0], ids[0]]}, "payload": {"updates": {"age": 65}}},
    )
    assert r.json()["dedupeBy"] is None
    stats, _ = await run(client, pool, r)
    assert (stats["successCount"], stats["skippedCount"]) == (2, 0)


async def test_only_declared_fields_are_accepted(client_for, account):
    acc, ids = account
    client = await client_for(acc)
    body = {"target": {"ids": ids}, "payload": {"updates": {"age": 1}}, "dedupeBy": "age"}
    r = await client.post("/bulk-actions", json=body)
    assert r.status_code == 422 and "dedupeBy" in r.json()["detail"]
    r = await client.post(
        "/bulk-actions/csv", files=csv_file(f"id,age\n{ids[0]},1\n"), data={"dedupeBy": "name; --"}
    )
    assert r.status_code == 422
    registry = (await client.get("/bulk-actions/registry")).json()
    assert registry["entities"][0]["dedupeFields"] == ["email"]
