"""Seed demo contacts.

  python -m scripts.seed --count 100000 --accounts acc_1,acc_2 [--reset]
  python -m scripts.seed --csv data/contacts_update.csv --count 5000 --account acc_1

The first form loads contacts into Postgres with COPY and prints an API key
per account. The second writes a
sample bulk-update CSV (id + some field changes, with a few deliberately bad
rows) for the CSV upload endpoint.
"""

import argparse
import asyncio
import csv
import random
from pathlib import Path

import asyncpg

from app.auth import issue_key
from app.config import get_settings
from app.db import create_pool, run_migrations

FIRST = [
    "Asha",
    "Ravi",
    "Meera",
    "Kabir",
    "Isha",
    "Arjun",
    "Nisha",
    "Vikram",
    "Tara",
    "Dev",
    "Anya",
    "Rohan",
    "Sara",
    "Neel",
    "Priya",
    "Aman",
    "Zoya",
    "Ishan",
    "Leela",
    "Omar",
]
LAST = ["Shah", "Patel", "Mehta", "Rao", "Iyer", "Khan", "Desai", "Nair", "Joshi", "Gupta"]
STATUSES = ["active", "inactive", "lead", "customer"]


def make_contact(account: str, n: int, rng: random.Random) -> tuple:
    first, last = rng.choice(FIRST), rng.choice(LAST)
    return (
        account,
        f"{first} {last}",
        f"{first.lower()}.{last.lower()}.{n}@example.com",
        rng.randint(18, 75),
        rng.choice(STATUSES),
    )


async def seed_db(count: int, accounts: list[str], reset: bool) -> None:
    pool = await create_pool()
    await run_migrations(pool)
    rng = random.Random(42)
    async with pool.acquire() as conn:
        if reset:
            await conn.execute("TRUNCATE contacts, bulk_actions, api_keys CASCADE")
        start = await conn.fetchval("SELECT coalesce(max(id), 0) FROM contacts")
        per_account = count // len(accounts)
        chunk = 50_000
        for account in accounts:
            for off in range(0, per_account, chunk):
                rows = [
                    make_contact(account, start + off + i, rng) for i in range(min(chunk, per_account - off))
                ]
                await conn.copy_records_to_table(
                    "contacts", records=rows, columns=["account_id", "name", "email", "age", "status"]
                )
            start += per_account
            print(f"seeded {per_account} contacts for {account}  X-API-Key: {await issue_key(conn, account)}")
        await conn.execute("ANALYZE contacts")
    await pool.close()


async def write_csv(path: Path, count: int, account: str) -> None:
    conn = await asyncpg.connect(get_settings().database_url)
    rows = await conn.fetch(
        "SELECT id, email FROM contacts WHERE account_id = $1 ORDER BY id LIMIT $2", account, count
    )
    await conn.close()
    if len(rows) < 10:
        raise SystemExit(f"need contacts for {account}; run the seed first")
    rng = random.Random(7)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["id", "name", "status", "age", "email"])
        for r in rows:
            w.writerow([r["id"], f"Updated Contact {r['id']}", rng.choice(STATUSES), rng.randint(20, 70), ""])
        # Deliberately bad rows so the logs have failures to show:
        w.writerow(["999999999", "Ghost", "active", "30", ""])  # not found
        w.writerow([rows[0]["id"], "", "not-a-status", "", ""])  # invalid status
        w.writerow([rows[1]["id"], "", "", "", rows[2]["email"]])  # duplicate email
        w.writerow(["abc", "Bad Id", "active", "", ""])  # invalid id
        w.writerow([rows[3]["id"], "", "", "", ""])  # nothing to update
    print(f"wrote {len(rows) + 5} rows to {path}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=10_000)
    ap.add_argument("--accounts", default="acc_1,acc_2")
    ap.add_argument("--reset", action="store_true")
    ap.add_argument("--csv", type=Path, help="write a sample update CSV instead of seeding")
    ap.add_argument("--account", default="acc_1")
    a = ap.parse_args()
    if a.csv:
        asyncio.run(write_csv(a.csv, a.count, a.account))
    else:
        asyncio.run(seed_db(a.count, [x.strip() for x in a.accounts.split(",")], a.reset))


if __name__ == "__main__":
    main()
