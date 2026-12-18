import asyncio
import time
import uuid

from app.config import Settings
from app.core.rate_limiter import SlidingWindowRateLimiter
from tests.conftest import wait_for_terminal


def limiter(redis, **kw):
    s = Settings(
        **{"rate_limit_per_minute": 100, "rate_limit_window_ms": 400, "rate_limit_jitter_ms": 0, **kw}
    )
    return SlidingWindowRateLimiter(redis, s)


def acct():
    return f"rl_{uuid.uuid4().hex[:8]}"


async def test_grants_up_to_limit_then_waits(redis_client):
    rl, a = limiter(redis_client), acct()
    assert await rl.acquire(a, 60) == 0
    assert await rl.acquire(a, 40) == 0
    wait = await rl.acquire(a, 1)
    assert 0 < wait <= 400
    await asyncio.sleep(wait / 1000 + 0.02)
    assert await rl.acquire(a, 1) == 0  # capacity freed exactly when promised


async def test_wait_is_until_enough_capacity_not_just_first_expiry(redis_client):
    rl, a = limiter(redis_client), acct()
    await rl.acquire(a, 30)
    await asyncio.sleep(0.15)
    await rl.acquire(a, 70)
    # Needs 50: freeing the 30 is not enough, must wait for the 70 (~400ms after it).
    wait = await rl.acquire(a, 50)
    assert wait > 300


async def test_accounts_are_isolated_and_overrides_apply(redis_client):
    a, b = acct(), acct()
    rl = limiter(redis_client, rate_limit_overrides={b: 1000})
    assert await rl.acquire(a, 100) == 0
    assert await rl.acquire(a, 1) > 0
    assert await rl.acquire(b, 900) == 0  # b has its own, larger budget


async def test_request_larger_than_limit_is_clamped_not_starved(redis_client):
    rl, a = limiter(redis_client), acct()
    assert await rl.acquire(a, 10_000) == 0
    assert (await rl.usage(a))["used"] == 100


async def test_no_rolling_window_ever_exceeds_limit(redis_client):
    """The guarantee a token bucket would break: replay every grant with Redis's
    own timestamps and check every window-sized interval."""
    window_ms, limit = 300, 50
    rl, a = limiter(redis_client, rate_limit_per_minute=limit, rate_limit_window_ms=window_ms), acct()
    grants: dict[str, tuple[float, int]] = {}

    async def hammer():
        end = time.monotonic() + 1.5
        while time.monotonic() < end:
            if await rl.acquire(a, 7) == 0:
                for member, score in await redis_client.zrange(rl.key(a), 0, -1, withscores=True):
                    grants[member] = (score, int(member.split(":")[0]))
            await asyncio.sleep(0.005)

    await asyncio.gather(*[hammer() for _ in range(5)])  # concurrent "workers"
    events = sorted(grants.values())
    assert sum(n for _, n in events) > limit * 3  # it really ran several windows
    for t0, _ in events:
        in_window = sum(n for t, n in events if t0 <= t < t0 + window_ms)
        assert in_window <= limit


async def test_usage_endpoint(client_for):
    r = await (await client_for("acc_nobody")).get("/rate-limits")
    body = r.json()
    assert r.status_code == 200
    assert body["used"] == 0 and body["limit"] == 10_000 and body["enabled"] is True


async def test_batch_size_clamped_to_account_limit(client_for, monkeypatch):
    from app.config import get_settings

    monkeypatch.setitem(get_settings().rate_limit_overrides, "acc_tiny", 20)
    client = await client_for("acc_tiny")
    r = await client.post(
        "/bulk-actions",
        json={
            "target": {"ids": [1]},
            "payload": {"updates": {"age": 1}},
            "batchSize": 500,
        },
    )
    assert r.json()["batchSize"] == 20


async def test_throttled_account_does_not_block_others(client_for, bulk_worker, pool, redis_client):
    slow, fast = acct(), acct()
    for a in (slow, fast):
        await pool.execute(
            "INSERT INTO contacts (account_id, name, email, age) "
            "SELECT $1, 'n'||g, 'e'||g||'.'||$1||'@example.com', 20 FROM generate_series(1, 12) g",
            a,
        )
    rl = limiter(
        redis_client,
        rate_limit_per_minute=4,
        rate_limit_window_ms=1000,
        rate_limit_jitter_ms=50,
        rate_limit_overrides={fast: 10_000},
    )
    slow_api, fast_api = await client_for(slow), await client_for(fast)
    bulk_worker.rate_gate = rl.acquire
    try:
        body = {"target": {"filter": {"age": 20}}, "payload": {"updates": {"age": 21}}, "batchSize": 4}
        t0 = time.monotonic()
        s_id = (await slow_api.post("/bulk-actions", json=body)).json()["id"]
        f_id = (await fast_api.post("/bulk-actions", json=body)).json()["id"]
        fast_stats = await wait_for_terminal(fast_api, f_id)
        slow_when_fast_done = (await slow_api.get(f"/bulk-actions/{s_id}/stats")).json()
        slow_stats = await wait_for_terminal(slow_api, s_id, max_wait=30)
        slow_time = time.monotonic() - t0
    finally:
        bulk_worker.rate_gate = None
    assert fast_stats["successCount"] == 12 and slow_stats["successCount"] == 12
    assert slow_when_fast_done["pending"] != 0  # the fast account did not wait for the slow one
    assert slow_time >= 2.0  # 12 entities at 4/sec: at least 3 windows
