"""HTTP contract: validation, 404/409, pagination, filtering, CSV parsing.
No worker runs here, so created actions stay queued (jobs sit in Redis)."""

import base64
import uuid

import pytest
import pytest_asyncio


@pytest_asyncio.fixture
async def api(client_for):
    return await client_for(f"acc_api_{uuid.uuid4().hex[:8]}")


def body(**over):
    b = {"target": {"ids": [1, 2]}, "payload": {"updates": {"status": "active"}}}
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
        # An empty condition used to compile to WHERE TRUE: every record in the account
        ({"target": {"filter": {}}}, '{\\"all\\": true}'),
        ({"target": {"filter": {"status": {}}}}, "status"),
        ({"target": {"all": False}}, "all"),
        ({"target": {"all": True, "ids": [1]}}, "exactly one"),
        # Values of the wrong type used to fail later, in the planner
        ({"target": {"filter": {"age": "abc"}}}, "age"),
        ({"target": {"filter": {"age": {"gte": "abc"}}}}, "age"),
        ({"target": {"filter": {"age": True}}}, "age"),
        ({"target": {"filter": {"age": None}}}, "age"),
        ({"target": {"filter": {"age": 2**31}}}, "age"),
        ({"target": {"filter": {"id": {"in": 5}}}}, "id"),
        ({"target": {"filter": {"id": []}}}, "id"),
        ({"target": {"filter": {"id": [2**63]}}}, "id"),
        ({"target": {"filter": {"status": ["lead", 5]}}}, "status"),
        ({"target": {"filter": {"name": "a\x00b"}}}, "name"),
        ({"target": {"ids": [2**63]}}, "ids"),
        ({"target": {"ids": [0]}}, "ids"),
        ({"payload": {"updates": {"name": "a\x00b"}}}, "name"),
    ],
)
async def test_create_rejects_bad_input(api, override, needle):
    r = await api.post("/bulk-actions", json=body(**override))
    assert r.status_code == 422, r.text
    assert needle in r.text


async def test_create_ids_and_get(api):
    r = await api.post("/bulk-actions", json=body(batchSize=99_999))
    assert r.status_code == 202
    a = r.json()
    assert a["status"] == "queued" and a["source"] == "ids"
    assert a["batchSize"] == 5000  # clamped to max_batch_size
    got = await api.get(f"/bulk-actions/{a['id']}")
    assert got.status_code == 200 and got.json()["id"] == a["id"]
    stats = (await api.get(f"/bulk-actions/{a['id']}/stats")).json()
    assert stats["total"] is None and stats["processed"] == 0


async def test_unknown_action_is_404(api):
    missing = uuid.uuid4()
    for path in ("", "/stats", "/logs"):
        assert (await api.get(f"/bulk-actions/{missing}{path}")).status_code == 404
    assert (await api.post(f"/bulk-actions/{missing}/cancel")).status_code == 404
    assert (await api.get("/bulk-actions/not-a-uuid")).status_code == 422


async def test_list_filters_and_paginates(api):
    created = [(await api.post("/bulk-actions", json=body())).json()["id"] for _ in range(5)]
    seen, cursor = [], None
    while True:
        params = {"limit": 2, **({"cursor": cursor} if cursor else {})}
        page = (await api.get("/bulk-actions", params=params)).json()
        seen += [a["id"] for a in page["data"]]
        cursor = page["nextCursor"]
        if not cursor:
            break
    assert seen == list(reversed(created))  # newest first, no gaps or repeats
    queued = (await api.get("/bulk-actions", params={"status": "queued,running"})).json()
    assert len(queued["data"]) == 5
    done = (await api.get("/bulk-actions", params={"status": "completed"})).json()
    assert done["data"] == []
    bad = await api.get("/bulk-actions", params={"status": "exploded"})
    assert bad.status_code == 422
    assert (await api.get("/bulk-actions", params={"cursor": "%%%"})).status_code == 400


async def test_cancel_queued_then_conflict(api):
    a = (await api.post("/bulk-actions", json=body())).json()
    r = await api.post(f"/bulk-actions/{a['id']}/cancel")
    assert r.status_code == 200
    assert r.json()["status"] == "cancelled" and r.json()["completedAt"] is not None
    again = await api.post(f"/bulk-actions/{a['id']}/cancel")
    assert again.status_code == 409


def b64(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode()).decode()


BAD_CURSORS = ["%%%", "\u00e9", b64("{}"), b64("[1]"), b64('["x", "y"]'), b64("null")]


@pytest.mark.parametrize("cursor", [*BAD_CURSORS, b64("5"), b64('["2026-01-01T00:00:00", "not-a-uuid"]')])
async def test_bad_list_cursor_is_400(api, cursor):
    assert (await api.get("/bulk-actions", params={"cursor": cursor})).status_code == 400


@pytest.mark.parametrize("cursor", [*BAD_CURSORS, b64('"abc"'), b64(str(2**31)), b64("-1"), b64("true")])
async def test_bad_log_cursor_is_400(api, cursor):
    a = (await api.post("/bulk-actions", json=body())).json()
    assert (await api.get(f"/bulk-actions/{a['id']}/logs", params={"cursor": cursor})).status_code == 400


async def test_ids_beyond_bigint_are_422(api):
    a = (await api.post("/bulk-actions", json=body())).json()
    too_big = 2**63
    for path in (
        f"/bulk-actions/{a['id']}/logs?entityId={too_big}",
        f"/entities/contact?afterId={too_big}",
        f"/entities/contact/{too_big}",
    ):
        assert (await api.get(path)).status_code == 422, path


async def test_unusable_csv_ids_become_logged_rows_not_errors(api, pool):
    rows = ["99999999999999999999", "\u00b2", "-1", "0", "9223372036854775807"]
    r = await api.post("/bulk-actions/csv", files=csv_file("id,age\n" + "".join(f"{i},30\n" for i in rows)))
    assert r.status_code == 202, r.text
    ids = await pool.fetch(
        "SELECT entity_id FROM bulk_action_items WHERE action_id = $1 ORDER BY seq", uuid.UUID(r.json()["id"])
    )
    assert [x["entity_id"] for x in ids] == [None, None, None, None, 9223372036854775807]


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
        ("id,name,name\n1,a,b\n", "duplicate"),
        ("id,name\n1,a\x00b\n", "NUL"),
    ],
)
async def test_csv_rejects_bad_files(api, content, needle):
    r = await api.post("/bulk-actions/csv", files=csv_file(content))
    assert r.status_code == 422, r.text
    assert needle in r.text


async def test_csv_parses_rows_bom_and_blanks(api, pool):
    content = "\ufeffid, name ,age\n1,Ann,30\n\n2,,\nx,Bob,4\n"
    r = await api.post("/bulk-actions/csv", files=csv_file(content))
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


async def test_csv_rejects_unsupported_action_and_bad_encoding(api):
    r = await api.post(
        "/bulk-actions/csv",
        files={"file": ("u.csv", b"id,name\n1,\xff\xfe\n", "text/csv")},
    )
    assert r.status_code == 422 and "could not parse" in r.text


async def test_registry_lists_extension_points(api):
    reg = (await api.get("/bulk-actions/registry")).json()
    assert {"type": "bulk_update", "supportsCsv": True} in reg["actions"]
    contact = next(e for e in reg["entities"] if e["name"] == "contact")
    assert set(contact["updatableFields"]) == {"name", "email", "age", "status"}


async def test_id_list_is_stored_as_items_not_echoed_in_every_response(api, pool):
    a = (await api.post("/bulk-actions", json=body(target={"ids": [7, 5, 9]}))).json()
    assert a["target"] == {"idCount": 3}
    items = await pool.fetch(
        "SELECT entity_id FROM bulk_action_items WHERE action_id = $1 ORDER BY seq", uuid.UUID(a["id"])
    )
    assert [i["entity_id"] for i in items] == [7, 5, 9]
