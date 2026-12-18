"""An account must never see or affect another account's data."""

import uuid

import pytest
import pytest_asyncio

ANY_ID = "00000000-0000-4000-8000-000000000000"
ACTION_PATHS = ["", "/stats", "/logs", "/progress"]


@pytest_asyncio.fixture
async def victim(account, make_action):
    """An account with contacts and one queued action."""
    acc, ids = account
    action_id = await make_action(acc, "ids", {"ids": ids[:2]}, {"updates": {"age": 40}})
    return acc, ids, action_id


@pytest_asyncio.fixture
async def attacker(client_for):
    return await client_for(f"attacker_{uuid.uuid4().hex[:8]}")


@pytest.mark.parametrize("key", [None, "", "bap_not-a-real-key"])
@pytest.mark.parametrize(
    "method, path",
    [
        ("GET", "/bulk-actions"),
        ("POST", "/bulk-actions"),
        ("POST", "/bulk-actions/csv"),
        ("GET", "/bulk-actions/registry"),
        ("GET", f"/bulk-actions/{ANY_ID}"),
        ("GET", f"/bulk-actions/{ANY_ID}/stats"),
        ("GET", f"/bulk-actions/{ANY_ID}/logs"),
        ("GET", f"/bulk-actions/{ANY_ID}/progress"),
        ("POST", f"/bulk-actions/{ANY_ID}/cancel"),
        ("GET", "/entities/contact"),
        ("GET", "/entities/contact/1"),
        ("GET", "/rate-limits"),
    ],
)
async def test_requests_without_a_valid_key_are_rejected(client, method, path, key):
    kwargs = {"headers": {"X-API-Key": key}} if key is not None else {}
    if method == "POST" and path == "/bulk-actions":
        kwargs["json"] = {"target": {"ids": [1]}, "payload": {"updates": {"age": 1}}}
    if path.endswith("/csv"):
        kwargs["files"] = {"file": ("u.csv", b"id,age\n1,2\n", "text/csv")}
    assert (await client.request(method, path, **kwargs)).status_code == 401


async def test_revoked_key_stops_working(client_for, pool):
    acc = f"revoked_{uuid.uuid4().hex[:8]}"
    api = await client_for(acc)
    assert (await api.get("/bulk-actions")).status_code == 200
    await pool.execute("UPDATE api_keys SET revoked_at = now() WHERE account_id = $1", acc)
    assert (await api.get("/bulk-actions")).status_code == 401


@pytest.mark.parametrize("path", ACTION_PATHS)
async def test_other_accounts_action_looks_missing(attacker, victim, pool, path):
    _, _, action_id = victim
    # Finished, so the progress stream closes even if the attacker gets in.
    await pool.execute(
        "UPDATE bulk_actions SET status = 'completed', completed_at = now() WHERE id = $1", action_id
    )
    r = await attacker.get(f"/bulk-actions/{action_id}{path}")
    assert r.status_code == 404  # 404, not 403: do not confirm that the id exists


async def test_cannot_cancel_another_accounts_action(attacker, victim, pool):
    _, _, action_id = victim
    assert (await attacker.post(f"/bulk-actions/{action_id}/cancel")).status_code == 404
    assert await pool.fetchval("SELECT status FROM bulk_actions WHERE id = $1", action_id) == "queued"


async def test_list_shows_only_own_actions(attacker, victim):
    acc, _, _ = victim
    assert (await attacker.get("/bulk-actions")).json()["data"] == []
    assert (await attacker.get("/bulk-actions", params={"accountId": acc})).json()["data"] == []


async def test_cannot_read_another_accounts_records(attacker, victim):
    acc, ids, _ = victim
    assert (await attacker.get(f"/entities/contact/{ids[0]}")).status_code == 404
    r = await attacker.get("/entities/contact", params={"accountId": acc})
    assert r.json() == {"total": 0, "data": []}


async def test_account_is_taken_from_the_key_not_the_request(attacker, victim):
    acc, ids, _ = victim
    payload = {"target": {"ids": ids[:1]}, "payload": {"updates": {"age": 1}}}
    spoofed = await attacker.post("/bulk-actions", json={"accountId": acc, **payload})
    assert spoofed.status_code == 422  # rejected loudly rather than silently ignored
    own = await attacker.post("/bulk-actions", json=payload)
    assert own.status_code == 202 and own.json()["accountId"].startswith("attacker_")


async def test_csv_account_is_taken_from_the_key(attacker, victim):
    acc, ids, _ = victim
    r = await attacker.post(
        "/bulk-actions/csv",
        data={"accountId": acc},
        files={"file": ("u.csv", f"id,age\n{ids[0]},1\n".encode(), "text/csv")},
    )
    assert r.status_code == 202 and r.json()["accountId"].startswith("attacker_")
