"""API keys: each key belongs to exactly one account (tenant)."""

import hashlib
import secrets

import asyncpg

from app.db import DbConn

KEY_PREFIX = "bap_"  # makes a leaked key recognisable to secret scanners


def hash_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


async def issue_key(db: asyncpg.Pool | DbConn, account_id: str) -> str:
    """Create a key for an account. The plain key is returned once, never stored."""
    key = KEY_PREFIX + secrets.token_urlsafe(32)
    await db.execute("INSERT INTO api_keys (key_hash, account_id) VALUES ($1, $2)", hash_key(key), account_id)
    return key


async def account_for_key(db: asyncpg.Pool | DbConn, key: str) -> str | None:
    return await db.fetchval(
        "SELECT account_id FROM api_keys WHERE key_hash = $1 AND revoked_at IS NULL", hash_key(key)
    )
