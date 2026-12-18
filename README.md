# Bulk Action Platform

A backend service that runs bulk actions, such as updating several fields at once, over CRM records
like contacts. An action can cover up to a million records. Workers process it in batches, and every
record gets a log entry: success, failed or skipped.

**Stack:** Python 3.12, FastAPI, BullMQ on Redis, Postgres 16, Docker Compose.

| | |
|---|---|
| [Design decisions](docs/decisions.md) | What was chosen, why, and what it costs |
| [Optional features](docs/optional-features.md) | Rate limiting, de-duplication and scheduling |
| [Postman collection](postman/bulk-action-platform.postman_collection.json) | Every endpoint, in a runnable order |
| [Contributing](CONTRIBUTING.md) | Workflow, tests, adding an action or entity |

## Run it

You need Docker, [uv](https://docs.astral.sh/uv/) and `make`.

```bash
make install        # dependencies and git hooks
make up             # Postgres, Redis, API and 2 workers
make seed           # 10,000 demo contacts; prints an API key per account
```

`make seed` starts from an empty database each time: it clears contacts, actions and keys.

The API is at http://localhost:8000, with interactive docs at http://localhost:8000/docs.

```bash
export KEY=bap_...  # printed by make seed

# Make every lead aged 30 or over a customer
curl -X POST localhost:8000/bulk-actions -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -d '{"target": {"filter": {"status": "lead", "age": {"gte": 30}}},
       "payload": {"updates": {"status": "customer"}}}'

curl -H "X-API-Key: $KEY" localhost:8000/bulk-actions/<id>/stats
curl -N -H "X-API-Key: $KEY" localhost:8000/bulk-actions/<id>/progress   # live
```

## How it works

```mermaid
flowchart LR
    Client -->|create, read| API
    API -->|action| PG[(Postgres)]
    API -->|plan job| Q[[Redis / BullMQ]]
    Q --> W[Workers x N]
    W -->|batch jobs| Q
    W -->|updates, logs, counters| PG
    W -.->|progress| API
    API -.->|SSE| Client
```

1. **Create.** The API checks the request, stores the action and returns `202` at once.
2. **Plan.** A worker writes one item row per target record and splits them into batches. The set of
   records is fixed from here on.
3. **Run.** Workers pick up batches. Each batch updates its records and writes their outcomes and the
   counters in one transaction.
4. **Finish.** The batch that completes the count closes the action.

**When things go wrong**

- **A worker dies:** its unfinished batch rolls back and runs again. Finished records are not repeated.
- **One record is invalid:** only that record fails, with a reason in the log.
- **Jobs are lost, even all of Redis:** every minute, unfinished actions that have stopped moving get
  their missing jobs back from Postgres.
- **An account goes over its limit:** its batches wait while other accounts continue.

## API

Every request except `/health` needs an `X-API-Key` header. The key decides the account, and an account
only ever sees its own data.

| Endpoint | Purpose |
|---|---|
| `POST /bulk-actions` | Create from ids, a filter, or `{"all": true}` |
| `POST /bulk-actions/csv` | Create from a CSV with different values per row |
| `GET /bulk-actions` | List, newest first; filter by `status` |
| `GET /bulk-actions/{id}` | Details and status |
| `GET /bulk-actions/{id}/stats` | Success, failed and skipped counts, progress, rate, ETA |
| `GET /bulk-actions/{id}/logs` | One entry per record; filter by `status` and `entityId` |
| `GET /bulk-actions/{id}/progress` | Live progress (Server-Sent Events) |
| `POST /bulk-actions/{id}/cancel` | Stop; records not yet processed are logged as skipped |
| `GET /bulk-actions/registry` | Available actions and entities, with their fields |
| `GET /rate-limits` | Your usage in the current window |
| `GET /entities/contact`, `GET /entities/contact/{id}` | Look at records before and after |
| `GET /health` | Health check |

- **Filters:** `{"status": "lead"}`, `{"id": [1, 2]}`, `{"age": {"gte": 30, "lt": 60}}`. Operators are
  `eq`, `ne`, `gt`, `gte`, `lt`, `lte` and `in`.
- **Duplicates:** add `"dedupeBy": "email"` when creating to process each email once. Later entries are
  logged as skipped.
- **Scheduling:** add `"scheduledAt": "2027-11-22T23:15:00+05:30"` to start later. It can be cancelled until
  then.
- **Safe retries:** send an `Idempotency-Key` header when creating. Repeating the request returns the
  original action instead of starting a second one.
- **Pages:** lists and logs return `nextCursor`; pass it back as `cursor`.

## Performance

`make bench` updates every contact of a test account through the API, then checks in the database that
every row changed. The rate limiter is off for the benchmark.

Apple M4 laptop, whole stack in Docker, median of 3 runs, batch size 500, planning included:

| Workers | 200,000 contacts | 1,000,000 contacts |
|---|---|---|
| 1 | 4.3M per minute | 2.1M per minute |
| 2 | 4.5M per minute | 2.5M per minute |
| 4 | 4.4M per minute | 3.3M per minute |

- A million contacts took between 16 and 30 seconds.
- Results at 1M vary a lot between runs, so read them as a range and not as proof of linear scaling.
- For this action the limit is the single Postgres instance, not the workers. About 10 seconds of a 1M run
  is planning, which is one SQL statement.

To add workers: `make up WORKERS=4`.

## Security

- API keys are random 256-bit values, stored only as hashes, and can be revoked with
  `uv run python -m scripts.api_key revoke <account>`.
- Field names are checked against a whitelist and values are always bound parameters.
- Body size, CSV rows, ids per request and jobs per action are all limited.
- Internal error text is kept out of customer logs. Containers run as a non-root user.

## Tests

```bash
make check     # lint, types and tests; needs `make up`
make ci        # the same on throwaway containers, plus the Docker build
```

Tests run against real Postgres and Redis, because transactions, locks and job delivery are where the
bugs are. Each bug fix has its failing test committed first, so the history shows the test catching it.

## Known limits

- Logs are kept forever. Real use needs a retention policy or partitioning.
- A batch that always crashes its worker would be retried each time the recovery check runs.
- The key is checked after the request body is read, so someone without a key can still send up to the
  size limit. A gateway should sit in front.
- Migrations are plain SQL files, each applied once on startup. There are no down migrations.
- Settings are environment variables, listed in [.env.example](.env.example).
