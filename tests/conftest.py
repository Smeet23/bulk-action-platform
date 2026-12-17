"""Integration tests against real Postgres (docker compose up -d postgres redis).
They use a separate database, bulk_test, recreated per session."""

import os
import uuid

import asyncpg
import pytest
import pytest_asyncio

ADMIN_URL = os.environ.get("TEST_ADMIN_DATABASE_URL", "postgresql://bulk:bulk@localhost:5433/bulk")
TEST_URL = ADMIN_URL.rsplit("/", 1)[0] + "/bulk_test"
os.environ["DATABASE_URL"] = TEST_URL

from app.db import create_pool, run_migrations  # noqa: E402  (after env is set)


@pytest_asyncio.fixture(scope="session")
async def pool():
    admin = await asyncpg.connect(ADMIN_URL)
    await admin.execute("DROP DATABASE IF EXISTS bulk_test WITH (FORCE)")
    await admin.execute("CREATE DATABASE bulk_test")
    await admin.close()
    p = await create_pool()
    await run_migrations(p)
    yield p
    await p.close()


@pytest_asyncio.fixture
async def account(pool):
    """A fresh account with 10 contacts: ids returned in order."""
    acc = f"acc_{uuid.uuid4().hex[:8]}"
    rows = await pool.fetch(
        "INSERT INTO contacts (account_id, name, email, age, status) "
        "SELECT $1, 'Person ' || g, 'p' || g || '.' || $1 || '@example.com', 30, "
        "CASE WHEN g % 2 = 0 THEN 'active' ELSE 'lead' END "
        "FROM generate_series(1, 10) g RETURNING id",
        acc,
    )
    return acc, [r["id"] for r in rows]


@pytest.fixture
def make_action(pool):
    async def _make(account_id, source, target, payload, batch_size=3, items=None):
        action_id = uuid.uuid4()
        await pool.execute(
            "INSERT INTO bulk_actions (id, account_id, entity_type, action_type, source, target, "
            "payload, status, batch_size) VALUES ($1,$2,'contact','bulk_update',$3,$4,$5,'queued',$6)",
            action_id, account_id, source, target, payload, batch_size,
        )
        if items:
            await pool.executemany(
                "INSERT INTO bulk_action_items (action_id, seq, entity_id, data) VALUES ($1,$2,$3,$4)",
                [(action_id, i, eid, data) for i, (eid, data) in enumerate(items)],
            )
        return str(action_id)

    return _make
