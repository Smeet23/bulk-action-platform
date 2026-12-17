import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app.api import bulk_actions, entities
from app.core.entities.base import InvalidRequest
from app.db import create_pool, run_migrations
from app.queues import Queues

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await create_pool()
    await run_migrations(app.state.pool)
    app.state.queues = Queues()
    yield
    await app.state.queues.close()
    await app.state.pool.close()


app = FastAPI(
    title="Bulk Action Platform",
    version="0.1.0",
    description="Queue-backed, entity-agnostic bulk actions for CRM records.",
    lifespan=lifespan,
)
app.include_router(bulk_actions.router)
app.include_router(entities.router)


@app.exception_handler(InvalidRequest)
async def invalid_request_handler(_: Request, exc: InvalidRequest):
    return JSONResponse(status_code=422, content={"detail": str(exc)})


@app.get("/health", tags=["meta"])
async def health():
    await app.state.pool.fetchval("SELECT 1")
    return {"status": "ok"}
