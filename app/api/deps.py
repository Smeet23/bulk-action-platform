import base64
import json
from typing import Any

import asyncpg
from fastapi import HTTPException, Request

from app.queues import Queues


def get_pool(request: Request) -> asyncpg.Pool:
    return request.app.state.pool


def get_queues(request: Request) -> Queues:
    return request.app.state.queues


def encode_cursor(value: Any) -> str:
    return base64.urlsafe_b64encode(json.dumps(value).encode()).decode()


def decode_cursor(cursor: str) -> Any:
    try:
        return json.loads(base64.urlsafe_b64decode(cursor.encode()))
    except ValueError:
        raise HTTPException(status_code=400, detail="invalid cursor") from None
