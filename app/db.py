import json
from pathlib import Path
from typing import Any

import asyncpg
from asyncpg.pool import PoolConnectionProxy

from app.config import get_settings

# A raw connection or one checked out of the pool: both expose the same API.
type DbConn = asyncpg.Connection[asyncpg.Record] | PoolConnectionProxy[asyncpg.Record]


def require_row(row: asyncpg.Record | None, what: str = "row") -> dict[str, Any]:
    """For queries that must return a row (INSERT/UPDATE ... RETURNING on a row
    we hold). Raises instead of asserting: asserts vanish under python -O."""
    if row is None:
        raise RuntimeError(f"expected {what}, query returned nothing")
    return dict(row)


MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"
_MIGRATION_LOCK = 724_001  # advisory lock key so concurrent api/worker boots don't race


async def _init_conn(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool() -> asyncpg.Pool:
    s = get_settings()
    pool = await asyncpg.create_pool(
        s.database_url, min_size=s.db_pool_min, max_size=s.db_pool_max, init=_init_conn
    )
    if pool is None:  # only None when created without awaiting
        raise RuntimeError("could not create the database pool")
    return pool


async def run_migrations(pool: asyncpg.Pool) -> None:
    """Apply the migrations/*.sql files that have not run yet, in order.

    Applied files are skipped, not repeated: even a no-op CREATE INDEX IF NOT EXISTS
    locks its table, which can deadlock with running batches when a worker starts."""
    async with pool.acquire() as conn:
        await conn.execute("SELECT pg_advisory_lock($1)", _MIGRATION_LOCK)
        try:
            await conn.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations "
                "(name TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())"
            )
            applied = {r["name"] for r in await conn.fetch("SELECT name FROM schema_migrations")}
            for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
                if path.name in applied:
                    continue
                async with conn.transaction():
                    await conn.execute(path.read_text())
                    await conn.execute("INSERT INTO schema_migrations (name) VALUES ($1)", path.name)
        finally:
            await conn.execute("SELECT pg_advisory_unlock($1)", _MIGRATION_LOCK)
