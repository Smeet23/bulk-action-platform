import json
from pathlib import Path

import asyncpg

from app.config import get_settings

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"
_MIGRATION_LOCK = 724_001  # advisory lock key so concurrent api/worker boots don't race


async def _init_conn(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool() -> asyncpg.Pool:
    s = get_settings()
    return await asyncpg.create_pool(
        s.database_url, min_size=s.db_pool_min, max_size=s.db_pool_max, init=_init_conn
    )


async def run_migrations(pool: asyncpg.Pool) -> None:
    """Apply every migrations/*.sql in order. Files are written to be re-runnable."""
    async with pool.acquire() as conn:
        await conn.execute("SELECT pg_advisory_lock($1)", _MIGRATION_LOCK)
        try:
            for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
                await conn.execute(path.read_text())
        finally:
            await conn.execute("SELECT pg_advisory_unlock($1)", _MIGRATION_LOCK)
