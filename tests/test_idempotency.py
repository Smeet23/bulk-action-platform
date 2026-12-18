"""A client that times out must be able to retry a create without running it twice."""

import asyncio
import uuid

import pytest

BODY = {"target": {"ids": [1, 2]}, "payload": {"updates": {"age": 41}}}


@pytest.fixture
async def api(client_for):
    return await client_for(f"acc_idem_{uuid.uuid4().hex[:8]}")


def headers(key="k1"):
    return {"Idempotency-Key": key}


def upload(text="id,age\n1,41\n"):
    return {"file": ("u.csv", text.encode(), "text/csv")}


async def count(api):
    return len((await api.get("/bulk-actions")).json()["data"])


async def test_retry_returns_the_original_action(api):
    first = await api.post("/bulk-actions", json=BODY, headers=headers())
    again = await api.post("/bulk-actions", json=BODY, headers=headers())
    assert (first.status_code, again.status_code) == (202, 202)
    assert again.json()["id"] == first.json()["id"]
    assert "idempotency-replayed" not in first.headers
    assert again.headers["idempotency-replayed"] == "true"
    assert await count(api) == 1


async def test_csv_retry_returns_the_original_action(api):
    first = await api.post("/bulk-actions/csv", files=upload(), headers=headers())
    again = await api.post("/bulk-actions/csv", files=upload(), headers=headers())
    assert again.status_code == 202 and again.json()["id"] == first.json()["id"]
    assert await count(api) == 1


async def test_concurrent_retries_create_one_action(api):
    rs = await asyncio.gather(*[api.post("/bulk-actions", json=BODY, headers=headers()) for _ in range(5)])
    assert {r.status_code for r in rs} == {202}
    assert len({r.json()["id"] for r in rs}) == 1


async def test_same_key_for_a_different_request_is_rejected(api):
    other = {**BODY, "payload": {"updates": {"age": 42}}}
    await api.post("/bulk-actions", json=BODY, headers=headers())
    assert (await api.post("/bulk-actions", json=other, headers=headers())).status_code == 422
    r = await api.post("/bulk-actions/csv", files=upload(), headers=headers())
    assert r.status_code == 422
    assert await count(api) == 1


async def test_keys_belong_to_one_account(api, client_for):
    other = await client_for(f"acc_idem_{uuid.uuid4().hex[:8]}")
    a = await api.post("/bulk-actions", json=BODY, headers=headers())
    b = await other.post("/bulk-actions", json=BODY, headers=headers())
    assert b.status_code == 202 and a.json()["id"] != b.json()["id"]


async def test_without_a_key_every_request_is_a_new_action(api):
    for _ in range(2):
        await api.post("/bulk-actions", json=BODY)
    assert await count(api) == 2


async def test_overlong_key_is_rejected(api):
    assert (await api.post("/bulk-actions", json=BODY, headers=headers("k" * 256))).status_code == 422
