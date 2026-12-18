import asyncio
import json
import uuid

from app.config import Settings
from app.core.progress import channel, publish_snapshot
from app.core.rate_limiter import SlidingWindowRateLimiter


def parse_sse(text: str) -> list[tuple[str, dict]]:
    events = []
    for block in text.split("\n\n"):
        lines = [x for x in block.splitlines() if x and not x.startswith(":")]
        ev = next((x[7:] for x in lines if x.startswith("event: ")), None)
        data = next((x[6:] for x in lines if x.startswith("data: ")), None)
        if ev and data:
            events.append((ev, json.loads(data)))
    return events


async def test_sse_streams_progress_throttle_and_done(client_for, bulk_worker, account, redis_client):
    acc, ids = account
    client = await client_for(acc)
    s = Settings(rate_limit_per_minute=4, rate_limit_window_ms=600, rate_limit_jitter_ms=0)
    bulk_worker.rate_gate = SlidingWindowRateLimiter(redis_client, s).acquire
    try:
        r = await client.post(
            "/bulk-actions",
            json={
                "target": {"ids": ids},
                "payload": {"updates": {"age": 90}},
                "batchSize": 2,
            },
        )
        action_id = r.json()["id"]
        resp = await client.get(f"/bulk-actions/{action_id}/progress", timeout=30)
    finally:
        bulk_worker.rate_gate = None
    assert resp.headers["content-type"].startswith("text/event-stream")
    events = parse_sse(resp.text)
    kinds = [k for k, _ in events]
    assert kinds[0] == "progress" and kinds[-1] == "done"
    assert "throttled" in kinds
    processed = [d["processed"] for k, d in events if k == "progress"]
    assert processed == sorted(processed)  # monotonic
    assert len(set(processed)) >= 3  # real intermediate updates
    final = events[-1][1]
    assert final["status"] == "completed" and final["successCount"] == 10


async def test_sse_on_finished_action_returns_snapshot_and_closes(client_for, bulk_worker, account):
    from tests.conftest import wait_for_terminal

    acc, ids = account
    client = await client_for(acc)
    r = await client.post(
        "/bulk-actions",
        json={
            "target": {"ids": ids[:2]},
            "payload": {"updates": {"age": 91}},
        },
    )
    await wait_for_terminal(client, r.json()["id"])
    resp = await client.get(f"/bulk-actions/{r.json()['id']}/progress")
    kinds = [k for k, _ in parse_sse(resp.text)]
    assert kinds == ["progress", "done"]


async def test_sse_unknown_action_404(client_for):
    client = await client_for("acc_sse")
    assert (await client.get(f"/bulk-actions/{uuid.uuid4()}/progress")).status_code == 404


async def test_late_messages_never_move_progress_back_or_hide_the_end(
    client_for, account, pool, make_action, redis_client
):
    """Workers publish after they commit, so messages can overtake each other."""
    acc, ids = account
    aid = await make_action(acc, "ids", {"ids": ids}, {"updates": {"age": 92}})
    base = dict(await pool.fetchrow("SELECT * FROM bulk_actions WHERE id = $1", uuid.UUID(aid)))

    def snapshot(processed, status="running"):
        return {**base, "total": 10, "success_count": processed, "status": status}

    client = await client_for(acc)
    stream = asyncio.create_task(client.get(f"/bulk-actions/{aid}/progress"))
    async with asyncio.timeout(5):
        while not dict(await redis_client.pubsub_numsub(channel(aid))).get(channel(aid)):  # noqa: ASYNC110
            await asyncio.sleep(0.02)
    await publish_snapshot(redis_client, snapshot(6))
    await asyncio.sleep(0.4)  # longer than the flush interval, so 6 is on the wire
    await publish_snapshot(redis_client, snapshot(3))
    await asyncio.sleep(0.4)
    await publish_snapshot(redis_client, snapshot(10, "completed"))
    await publish_snapshot(redis_client, snapshot(9))
    events = parse_sse((await asyncio.wait_for(stream, 4)).text)

    processed = [d["processed"] for k, d in events if k == "progress"]
    assert processed == sorted(processed)
    assert events[-1][0] == "done" and events[-1][1]["processed"] == 10
