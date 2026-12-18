"""Measure end-to-end bulk update throughput against the running stack.

  python -m scripts.benchmark --entities 200000 --runs 3

Creates its own account and contacts, updates every one of them through the
HTTP API, then checks the contacts table itself: a run only counts if every
row really changed. Run the workers with RATE_LIMIT_ENABLED=false, otherwise
this measures the rate limiter. `make bench` does that for 1, 2 and 4 workers.
"""

import argparse
import asyncio
import statistics
import uuid

import asyncpg
import httpx

from app.auth import issue_key
from app.db import create_pool

TIMEOUT_S = 900


async def create_contacts(pool: asyncpg.Pool, account: str, count: int) -> None:
    await pool.execute(
        "INSERT INTO contacts (account_id, name, email, age) "
        "SELECT $1, 'Bench ' || g, 'bench.' || g || '@example.com', 20 FROM generate_series(1, $2::int) g",
        account,
        count,
        timeout=TIMEOUT_S,
    )
    await pool.execute("ANALYZE contacts", timeout=TIMEOUT_S)


async def run_once(
    api: httpx.AsyncClient, pool: asyncpg.Pool, account: str, age: int, batch_size: int
) -> dict[str, float]:
    r = await api.post(
        "/bulk-actions",
        json={"target": {"all": True}, "payload": {"updates": {"age": age}}, "batchSize": batch_size},
    )
    r.raise_for_status()
    action_id = r.json()["id"]
    async with asyncio.timeout(TIMEOUT_S):
        while True:
            action = (await api.get(f"/bulk-actions/{action_id}")).json()
            if action["completedAt"]:
                break
            await asyncio.sleep(0.5)
    stats = action["stats"]
    changed = await pool.fetchval(
        "SELECT count(*) FROM contacts WHERE account_id = $1 AND age = $2", account, age
    )
    if not stats["successCount"] == stats["total"] == changed:
        raise SystemExit(f"run is invalid: {stats}, rows changed: {changed}")
    # Database timestamps, from the request to the last batch, so planning counts too.
    seconds = await pool.fetchval(
        "SELECT extract(epoch FROM completed_at - created_at)::float8 FROM bulk_actions WHERE id = $1",
        uuid.UUID(action_id),
    )
    return {"seconds": seconds, "per_minute": stats["total"] / seconds * 60}


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://localhost:8000")
    ap.add_argument("--entities", type=int, default=200_000)
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--batch-size", type=int, default=500)
    ap.add_argument("--label", default="")
    a = ap.parse_args()

    pool = await create_pool()
    account = f"bench_{uuid.uuid4().hex[:8]}"
    key = await issue_key(pool, account)
    await create_contacts(pool, account, a.entities)
    async with httpx.AsyncClient(base_url=a.url, headers={"X-API-Key": key}, timeout=60) as api:
        results = []
        for n in range(a.runs):
            r = await run_once(api, pool, account, 30 + n, a.batch_size)
            print(f"{a.label} run {n + 1}: {r['seconds']:.1f} s, {r['per_minute']:,.0f} entities/min")
            results.append(r["per_minute"])
    print(f"{a.label} median: {statistics.median(results):,.0f} entities/min (data kept under {account})")
    await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
