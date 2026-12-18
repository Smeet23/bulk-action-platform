"""Workers are started while others are busy, so startup must not touch live tables."""

import asyncio

from app.db import MIGRATIONS_DIR, run_migrations


async def test_starting_a_process_does_not_wait_for_running_batches(pool):
    async with pool.acquire() as conn, conn.transaction():
        # The lock a running batch holds. Re-running the migrations would wait for it.
        await conn.execute("LOCK TABLE bulk_actions, bulk_action_items IN ROW EXCLUSIVE MODE")
        await asyncio.wait_for(run_migrations(pool), 3)


async def test_concurrent_starts_apply_each_migration_once(pool):
    await asyncio.gather(*[run_migrations(pool) for _ in range(4)])
    applied = await pool.fetch("SELECT name FROM schema_migrations ORDER BY name")
    assert [r["name"] for r in applied] == sorted(p.name for p in MIGRATIONS_DIR.glob("*.sql"))
