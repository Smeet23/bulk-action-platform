import base64
import json
from typing import Annotated, Any

import asyncpg
from fastapi import Depends, HTTPException, Request
from fastapi.security import APIKeyHeader

from app.auth import account_for_key
from app.queues import Queues

_api_key = APIKeyHeader(name="X-API-Key", auto_error=False, description="Identifies the account")


def get_pool(request: Request) -> asyncpg.Pool:
    return request.app.state.pool


def get_queues(request: Request) -> Queues:
    return request.app.state.queues


async def current_account(
    pool: Annotated[asyncpg.Pool, Depends(get_pool)], key: Annotated[str | None, Depends(_api_key)]
) -> str:
    """The account the caller acts for. This is the only source of account ids
    in the API: one sent in a request is never trusted."""
    account = await account_for_key(pool, key) if key else None
    if account is None:
        raise HTTPException(
            status_code=401, detail="missing or invalid API key", headers={"WWW-Authenticate": "ApiKey"}
        )
    return account


Pool = Annotated[asyncpg.Pool, Depends(get_pool)]
Account = Annotated[str, Depends(current_account)]


def encode_cursor(value: Any) -> str:
    return base64.urlsafe_b64encode(json.dumps(value).encode()).decode()


def decode_cursor(cursor: str) -> Any:
    try:
        return json.loads(base64.urlsafe_b64decode(cursor.encode()))
    except ValueError:
        raise HTTPException(status_code=400, detail="invalid cursor") from None
