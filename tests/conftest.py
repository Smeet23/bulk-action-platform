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
# Separate Redis DB so tests never feed jobs to the docker-compose workers.
TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://localhost:6380/15")
os.environ["REDIS_URL"] = TEST_REDIS_URL

import asyncio  # noqa: E402

import httpx  # noqa: E402
import redis.asyncio as aioredis  # noqa: E402

from app.db import create_pool, run_migrations  # noqa: E402  (after env is set)


@pytest_asyncio.fixture(scope="session")
async def pool():
    admin = await asyncpg.connect(ADMIN_URL)
    await admin.execute("DROP DATABASE IF EXISTS bulk_test WITH (FORCE)")
    await admin.execute("CREATE DATABASE bulk_test")
    await admin.close()
    r = aioredis.from_url(TEST_REDIS_URL)
    await r.flushdb()
    await r.aclose()
    p = await create_pool()
    await run_migrations(p)
    yield p
    await p.close()


@pytest_asyncio.fixture(scope="session")
async def client(pool):
    from app.main import app

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            yield c


@pytest_asyncio.fixture
async def client_for(client, pool):
    """client_for(account_id) -> an HTTP client authenticated as that account."""
    from app.auth import issue_key
    from app.main import app

    opened = []

    async def _make(account_id):
        c = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"X-API-Key": await issue_key(pool, account_id)},
        )
        opened.append(c)
        return c

    yield _make
    for c in opened:
        await c.aclose()


@pytest_asyncio.fixture(scope="session")
async def bulk_worker(pool):
    """A real BullMQ worker (plan + batch queues) running in-process."""
    from bullmq import Worker

    from app.queues import BATCH_QUEUE, PLAN_QUEUE, Queues
    from app.worker import BulkWorker

    queues = Queues()
    redis = aioredis.from_url(TEST_REDIS_URL, decode_responses=True)
    await redis.flushdb()  # drop jobs left by API tests that ran without a worker
    bw = BulkWorker(pool, queues, redis)
    opts = {"connection": TEST_REDIS_URL, "concurrency": 4}
    workers = [Worker(PLAN_QUEUE, bw.process_plan, opts), Worker(BATCH_QUEUE, bw.process_batch, opts)]
    yield bw
    await asyncio.gather(*(w.close() for w in workers))
    await queues.close()
    await redis.aclose()


async def wait_for_terminal(client, action_id, max_wait=20.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max_wait
    while True:
        stats = (await client.get(f"/bulk-actions/{action_id}/stats")).json()
        done = stats["status"] in ("completed", "failed", "cancelled") and stats["pending"] in (0, None)
        if done or loop.time() > deadline:
            return stats
        await asyncio.sleep(0.1)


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
            action_id,
            account_id,
            source,
            target,
            payload,
            batch_size,
        )
        if source == "ids":  # as the API does: ids are written as items up front
            items = [(eid, None) for eid in target["ids"]]
        if items:
            await pool.executemany(
                "INSERT INTO bulk_action_items (action_id, seq, entity_id, data) VALUES ($1,$2,$3,$4)",
                [(action_id, i, eid, data) for i, (eid, data) in enumerate(items)],
            )
        return str(action_id)

    return _make


@pytest_asyncio.fixture
async def redis_client():
    r = aioredis.from_url(TEST_REDIS_URL, decode_responses=True)
    yield r
    await r.aclose()
