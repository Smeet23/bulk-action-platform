import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import redis.asyncio as aioredis
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app.api import bulk_actions, entities, progress
from app.api.deps import Account
from app.api.limits import BodySizeLimitMiddleware
from app.config import get_settings
from app.core.entities.base import InvalidRequestError
from app.core.rate_limiter import SlidingWindowRateLimiter
from app.db import create_pool, run_migrations
from app.queues import Queues

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    app.state.pool = await create_pool()
    await run_migrations(app.state.pool)
    app.state.queues = Queues()
    app.state.redis = aioredis.from_url(get_settings().redis_url, decode_responses=True)
    app.state.limiter = SlidingWindowRateLimiter(app.state.redis, get_settings())
    yield
    await app.state.redis.aclose()
    await app.state.queues.close()
    await app.state.pool.close()


app = FastAPI(
    title="Bulk Action Platform",
    version="0.1.0",
    description="Queue-backed, entity-agnostic bulk actions for CRM records.",
    lifespan=lifespan,
)
app.add_middleware(BodySizeLimitMiddleware)
# progress router first: its static sub-path must not be shadowed
app.include_router(progress.router)
app.include_router(bulk_actions.router)
app.include_router(entities.router)


@app.exception_handler(InvalidRequestError)
async def invalid_request_handler(_: Request, exc: InvalidRequestError) -> JSONResponse:
    return JSONResponse(status_code=422, content={"detail": str(exc)})


@app.get("/health", tags=["meta"])
async def health() -> dict[str, str]:
    await app.state.pool.fetchval("SELECT 1")
    return {"status": "ok"}


@app.get("/rate-limits", tags=["meta"], summary="Your usage in the current rolling window")
async def rate_limit_usage(account: Account) -> dict[str, Any]:
    usage = await app.state.limiter.usage(account)
    return {**usage, "enabled": get_settings().rate_limit_enabled}
