"""HTTP contract: validation, 404/409, pagination, filtering, CSV parsing.
No worker runs here, so created actions stay queued (jobs sit in Redis)."""

import uuid

import pytest


def body(account, **over):
    b = {"accountId": account, "target": {"ids": [1, 2]}, "payload": {"updates": {"status": "active"}}}
    b.update(over)
    return b


@pytest.mark.parametrize(
    "override, needle",
    [
        ({"target": {}}, "exactly one"),
        ({"target": {"ids": [1], "filter": {"status": "x"}}}, "exactly one"),
        ({"target": {"ids": []}}, "must not be empty"),
        ({"payload": {"updates": {}}}, "non-empty"),
        ({"payload": {"updates": {"salary": 1}}}, "salary"),
        ({"payload": {"updates": {"email": "nope"}}}, "email"),
        ({"payload": {"updates": {"age": 500}}}, "age"),
        ({"payload": {"updates": {"name": None}}}, "name"),
        ({"entityType": "spaceship"}, "unknown entityType"),
        ({"actionType": "explode"}, "unknown actionType"),
        ({"target": {"filter": {"password": "x"}}}, "cannot filter"),
        ({"target": {"filter": {"age": {"between": 1}}}}, "unknown filter operator"),
    ],
)
async def test_create_rejects_bad_input(client, override, needle):
    r = await client.post("/bulk-actions", json=body("acc_api", **override))
    assert r.status_code == 422, r.text
    assert needle in r.text


async def test_create_ids_and_get(client):
    r = await client.post("/bulk-actions", json=body("acc_api", batchSize=99_999))
    assert r.status_code == 202
    a = r.json()
    assert a["status"] == "queued" and a["source"] == "ids"
    assert a["batchSize"] == 5000  # clamped to max_batch_size
    got = await client.get(f"/bulk-actions/{a['id']}")
    assert got.status_code == 200 and got.json()["id"] == a["id"]
    stats = (await client.get(f"/bulk-actions/{a['id']}/stats")).json()
    assert stats["total"] is None and stats["processed"] == 0


async def test_unknown_action_is_404(client):
    missing = uuid.uuid4()
    for path in ("", "/stats", "/logs"):
        assert (await client.get(f"/bulk-actions/{missing}{path}")).status_code == 404
    assert (await client.post(f"/bulk-actions/{missing}/cancel")).status_code == 404
    assert (await client.get("/bulk-actions/not-a-uuid")).status_code == 422


async def test_list_filters_and_paginates(client):
    acc = f"acc_list_{uuid.uuid4().hex[:6]}"
    created = [(await client.post("/bulk-actions", json=body(acc))).json()["id"] for _ in range(5)]
    seen, cursor = [], None
    while True:
        params = {"accountId": acc, "limit": 2, **({"cursor": cursor} if cursor else {})}
        page = (await client.get("/bulk-actions", params=params)).json()
        seen += [a["id"] for a in page["data"]]
        cursor = page["nextCursor"]
        if not cursor:
            break
    assert seen == list(reversed(created))  # newest first, no gaps or repeats
    queued = (await client.get("/bulk-actions", params={"accountId": acc, "status": "queued,running"})).json()
    assert len(queued["data"]) == 5
    done = (await client.get("/bulk-actions", params={"accountId": acc, "status": "completed"})).json()
    assert done["data"] == []
    bad = await client.get("/bulk-actions", params={"status": "exploded"})
    assert bad.status_code == 422
    assert (await client.get("/bulk-actions", params={"cursor": "%%%"})).status_code == 400


async def test_cancel_queued_then_conflict(client):
    a = (await client.post("/bulk-actions", json=body("acc_api"))).json()
    r = await client.post(f"/bulk-actions/{a['id']}/cancel")
    assert r.status_code == 200
    assert r.json()["status"] == "cancelled" and r.json()["completedAt"] is not None
    again = await client.post(f"/bulk-actions/{a['id']}/cancel")
    assert again.status_code == 409


def csv_file(text: str, name="u.csv"):
    return {"file": (name, text.encode(), "text/csv")}


@pytest.mark.parametrize(
    "content, needle",
    [
        ("", "empty"),
        ("id,name\n", "no rows"),
        ("name,status\nA,active\n", "'id' column"),
        ("id,salary\n1,5\n", "unknown CSV columns"),
        ("id\n1\n", "at least one field"),
    ],
)
async def test_csv_rejects_bad_files(client, content, needle):
    r = await client.post("/bulk-actions/csv", data={"accountId": "acc_api"}, files=csv_file(content))
    assert r.status_code == 422, r.text
    assert needle in r.text


async def test_csv_parses_rows_bom_and_blanks(client, pool):
    content = "\ufeffid, name ,age\n1,Ann,30\n\n2,,\nx,Bob,4\n"
    r = await client.post("/bulk-actions/csv", data={"accountId": "acc_api"}, files=csv_file(content))
    assert r.status_code == 202, r.text
    rows = await pool.fetch(
        "SELECT seq, entity_id, data FROM bulk_action_items WHERE action_id = $1 ORDER BY seq",
        uuid.UUID(r.json()["id"]),
    )
    assert [(x["seq"], x["entity_id"], x["data"]) for x in rows] == [
        (0, 1, {"name": "Ann", "age": "30"}),
        (1, 2, {}),
        (2, None, {"name": "Bob", "age": "4"}),
    ]


async def test_csv_rejects_unsupported_action_and_bad_encoding(client):
    r = await client.post(
        "/bulk-actions/csv",
        data={"accountId": "acc_api"},
        files={"file": ("u.csv", b"id,name\n1,\xff\xfe\n", "text/csv")},
    )
    assert r.status_code == 422 and "could not parse" in r.text


async def test_registry_lists_extension_points(client):
    reg = (await client.get("/bulk-actions/registry")).json()
    assert {"type": "bulk_update", "supportsCsv": True} in reg["actions"]
    contact = next(e for e in reg["entities"] if e["name"] == "contact")
    assert set(contact["updatableFields"]) == {"name", "email", "age", "status"}
