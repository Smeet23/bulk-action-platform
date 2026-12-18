"""Manage API keys.

python -m scripts.api_key issue acc_1     # prints the key once
python -m scripts.api_key revoke acc_1    # revokes every key of the account
"""

import argparse
import asyncio

from app.auth import issue_key
from app.db import create_pool, run_migrations


async def run(command: str, account: str) -> None:
    pool = await create_pool()
    try:
        await run_migrations(pool)
        if command == "issue":
            print(await issue_key(pool, account))
        else:
            result = await pool.execute(
                "UPDATE api_keys SET revoked_at = now() WHERE account_id = $1 AND revoked_at IS NULL", account
            )
            print(f"revoked {result.split()[-1]} key(s) of {account}")
    finally:
        await pool.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["issue", "revoke"])
    ap.add_argument("account")
    a = ap.parse_args()
    asyncio.run(run(a.command, a.account))
