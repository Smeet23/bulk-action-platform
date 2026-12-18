# Design decisions

Each entry gives the decision, the reason, and what it costs.

## 1. One table is both the work list and the log

When an action is planned, every target becomes a row in `bulk_action_items` with no status. A batch is a
range of those rows. Processing a row writes its outcome to the same row.

- **Why:** progress, logs and remaining work can never disagree, because they are the same data. Records
  that start or stop matching a filter during a long run do not change what the action covers.
- **Instead of:** paging through the target table while updating it, which skips or repeats records when
  the update changes the field being filtered on.
- **Cost:** one row per target per action, so 1M rows for the largest actions. Old logs will need a retention
  policy or partitioning.

## 2. Postgres decides what is done; the queue only delivers

A batch writes the contact changes, the item outcomes and the action's counters in one transaction, and
only touches items that have no status yet.

- **Why:** BullMQ delivers a job at least once. A batch that runs twice finds nothing left to do, and a
  worker that dies halfway leaves nothing half-done.
- **Recovery:** every minute a reconciler asks Postgres which batches still have unprocessed items and
  replaces their jobs if they are missing or dead. Even losing all of Redis only delays an action.
- **Cost:** one counter update per batch on the action's row, so batches of the same action briefly wait for
  each other. Larger batches reduce that.

## 3. Fail the entity, not the batch

A batch is applied as one `UPDATE`. If a constraint rejects it, for example a duplicate email, the batch
is redone row by row using savepoints, so only the offending entities fail.

- Errors caused by an entity's **values** fail that entity.
- **Temporary** errors, such as a deadlock or a lost connection, roll back and retry the whole batch. They
  must not be reported to a customer as bad data.
- **Cost:** a batch containing a conflict is slower. Batches without one pay nothing.

## 4. Rate limit: an exact rolling window

Each account may process 10,000 entities in any 60 seconds. Grants are kept in a Redis sorted set, and one
Lua script checks and records them using Redis's clock.

- **Why not a token bucket:** it lets through up to twice the limit in one minute, when a full bucket is
  spent while it refills.
- **When the limit is reached,** the job is delayed until enough of the window has passed. That does not use
  up a retry or occupy a worker, so other accounts continue.
- **Cost:** usage is bursty. An account can spend its whole allowance at once and then wait for the window
  to pass.

## 5. Live progress: pub/sub for speed, Postgres for truth

`GET /bulk-actions/{id}/progress` is a Server-Sent Events stream. Workers publish after each batch, and
the API sends clients at most four updates a second.

- **Why SSE and not WebSockets:** data flows one way, it is plain HTTP, and clients reconnect easily.
- Pub/sub can lose or reorder messages. The stream therefore starts from Postgres, checks it again when
  nothing has arrived for 5 seconds, and drops any update older than the last one it accepted.
- **Cost:** a browser's `EventSource` cannot send the API key header. A browser client would use `fetch`
  or a short-lived token.

## 6. New entities and actions are plug-ins

The engine knows about batches, retries, limits and logs. It knows nothing about contacts or updates.

- **A new entity** is a table plus a definition: its updatable fields (a Pydantic model), column types and
  filterable fields.
- **A new action** implements one method: given a batch of items, return an outcome for each.
- Column and table names come only from these definitions, never from a request, and values are always bound
  parameters. That is what makes the generated SQL safe.

## 7. The API key is the only source of the account

Requests never say which account they are for. Every query filters on the account that owns the key, and
another account's action returns 404, so ids cannot be probed. Only a hash of each key is stored.

## 8. Updating everything must be explicit

An empty filter is an error. Targeting every record takes `{"all": true}`. A client bug that drops a
filter should not update a million records.

## Left out on purpose

- **An index for filtering logs by entity.** Over 1M rows the lookup took 19 ms without it and under 1 ms
  with it, but writing the 1M targets took 14.5 s instead of 6.9 s.
- **A cache for API keys.** It would save one indexed lookup per request and delay revocation.
