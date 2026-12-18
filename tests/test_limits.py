"""One request must not be able to exhaust memory or disk."""

import pytest

from app.config import Settings, get_settings

BOUNDARY = "b0undary"


def multipart(csv_text: str) -> bytes:
    return (
        f'--{BOUNDARY}\r\nContent-Disposition: form-data; name="file"; filename="u.csv"\r\n'
        f"Content-Type: text/csv\r\n\r\n{csv_text}\r\n--{BOUNDARY}--\r\n"
    ).encode()


async def in_chunks(data: bytes, size: int = 1000):
    for i in range(0, len(data), size):
        yield data[i : i + size]


@pytest.fixture
def small_limits(monkeypatch):
    s = get_settings()
    assert isinstance(s, Settings)
    for name, value in {"max_upload_bytes": 5000, "max_json_bytes": 2000, "max_csv_rows": 3}.items():
        monkeypatch.setitem(s.__dict__, name, value)


async def test_oversized_upload_is_rejected(client_for, small_limits):
    api = await client_for("acc_limits")
    big = "id,name\n" + "1,aaaaaaaaaa\n" * 1000
    r = await api.post("/bulk-actions/csv", files={"file": ("u.csv", big.encode(), "text/csv")})
    assert r.status_code == 413


async def test_oversized_upload_without_content_length_is_rejected(client_for, small_limits):
    api = await client_for("acc_limits")
    big = multipart("id,name\n" + "1,aaaaaaaaaa\n" * 1000)
    r = await api.post(
        "/bulk-actions/csv",
        content=in_chunks(big),
        headers={"Content-Type": f"multipart/form-data; boundary={BOUNDARY}"},
    )
    assert r.status_code == 413


async def test_oversized_json_is_rejected(client_for, small_limits):
    api = await client_for("acc_limits")
    body = {"target": {"ids": list(range(1, 2000))}, "payload": {"updates": {"age": 1}}}
    assert (await api.post("/bulk-actions", json=body)).status_code == 413


async def test_too_many_csv_rows_is_rejected_and_leaves_nothing_behind(client_for, small_limits, pool):
    api = await client_for("acc_limits_rows")
    r = await api.post(
        "/bulk-actions/csv", files={"file": ("u.csv", b"id,age\n1,1\n2,2\n3,3\n4,4\n", "text/csv")}
    )
    assert r.status_code == 422 and "3 rows" in r.text
    assert await pool.fetchval("SELECT count(*) FROM bulk_actions WHERE account_id = 'acc_limits_rows'") == 0


async def test_requests_within_the_limits_still_work(client_for, small_limits):
    api = await client_for("acc_limits")
    r = await api.post("/bulk-actions/csv", files={"file": ("u.csv", b"id,age\n1,1\n2,2\n3,3\n", "text/csv")})
    assert r.status_code == 202
