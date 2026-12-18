"""A new entity and a new action are plug-ins. These two exist only in this test:
they are registered and then used through the normal API, with no engine changes."""

import uuid

import pytest
from pydantic import BaseModel, ConfigDict

from app.core import engine
from app.core.actions.base import BulkActionHandler, Outcome
from app.core.entities.base import EntityDefinition, InvalidRequestError
from app.core.registry import ACTIONS, ENTITIES


class CompanyUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = None  # type: ignore[assignment]
    city: str | None = None


COMPANY = EntityDefinition(
    name="company",
    table="companies",
    update_model=CompanyUpdate,
    column_types={"id": "bigint", "name": "text", "city": "text"},
    filterable=frozenset({"id", "city"}),
)


class BulkDelete(BulkActionHandler):
    type = "bulk_delete"

    def validate_payload(self, entity, payload):
        if payload:
            raise InvalidRequestError("bulk_delete takes no payload")
        return {}

    async def process_batch(self, conn, ctx, items):
        rows = await conn.fetch(
            f"DELETE FROM {ctx.entity.table} WHERE account_id = $1 AND id = ANY($2::bigint[]) RETURNING id",  # noqa: S608
            ctx.account_id,
            [i.entity_id for i in items],
        )
        deleted = {r["id"] for r in rows}
        return [
            Outcome(i.seq, "success") if i.entity_id in deleted else Outcome(i.seq, "failed", "not found")
            for i in items
        ]


@pytest.fixture
async def companies(pool, monkeypatch):
    monkeypatch.setitem(ENTITIES, "company", COMPANY)
    monkeypatch.setitem(ACTIONS, "bulk_delete", BulkDelete())
    await pool.execute(
        "CREATE TABLE companies (id BIGSERIAL PRIMARY KEY, account_id TEXT NOT NULL, "
        "name TEXT NOT NULL, city TEXT, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())"
    )
    acc = f"acc_{uuid.uuid4().hex[:8]}"
    await pool.execute(
        "INSERT INTO companies (account_id, name, city) "
        "SELECT $1, 'Company ' || g, CASE WHEN g <= 4 THEN 'Pune' ELSE 'Surat' END "
        "FROM generate_series(1, 6) g",
        acc,
    )
    yield acc
    await pool.execute("DROP TABLE companies")


async def create_and_run(client, pool, body):
    r = await client.post("/bulk-actions", json={"entityType": "company", "batchSize": 2, **body})
    assert r.status_code == 202, r.text
    plan = await engine.plan_action(pool, r.json()["id"])
    for n in range(plan.batches):
        await engine.run_batch(pool, r.json()["id"], n)
    return (await client.get(f"/bulk-actions/{r.json()['id']}/stats")).json()


async def test_existing_action_works_on_a_new_entity(client_for, pool, companies):
    client = await client_for(companies)
    stats = await create_and_run(
        client,
        pool,
        {"target": {"filter": {"city": "Pune"}}, "payload": {"updates": {"city": "Mumbai"}}},
    )
    assert (stats["status"], stats["successCount"]) == ("completed", 4)
    assert await pool.fetchval("SELECT count(*) FROM companies WHERE city = 'Mumbai'") == 4


async def test_new_action_gets_batches_stats_and_logs_from_the_engine(client_for, pool, companies):
    client = await client_for(companies)
    ids = [r["id"] for r in await pool.fetch("SELECT id FROM companies ORDER BY id LIMIT 3")]
    stats = await create_and_run(
        client, pool, {"actionType": "bulk_delete", "target": {"ids": [*ids, 999_999]}, "payload": {}}
    )
    assert (stats["status"], stats["successCount"], stats["failureCount"]) == ("completed", 3, 1)
    logs = await client.get(f"/bulk-actions/{stats['actionId']}/logs", params={"status": "failed"})
    assert [(x["entityId"], x["reason"]) for x in logs.json()["data"]] == [(999_999, "not found")]
    assert await pool.fetchval("SELECT count(*) FROM companies") == 3
