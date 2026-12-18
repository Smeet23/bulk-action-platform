# Optional features: what is built and how the rest would be

| Feature | Status |
|---|---|
| Rate limit per account (10,000 entities a minute) | Built, see [decisions](decisions.md#4-rate-limit-an-exact-rolling-window) |
| Live progress over SSE | Built, see [decisions](decisions.md#5-live-progress-pubsub-for-speed-postgres-for-truth) |
| De-duplication by email | Designed below |
| Scheduled actions | Designed below |

## De-duplication by email

**Goal.** Within one bulk action, process each email once. Later entries with the same email are
skipped, and the logs say so.

Two different things can be duplicated, so the design has to name which one it handles:

- **Contacts already in the CRM** cannot share an email within an account. A unique index on
  `(account_id, lower(email))` prevents it today.
- **Entries in one action** can: a CSV may list the same person twice. This is the case that needs work.

**Request.** An optional field on create: `"dedupeBy": "email"`. Each entity definition declares which
fields it can be de-duplicated by, so the engine stays entity-agnostic.

**Where it runs.** In the planner, as one SQL statement, before any batch is queued:

1. Work out the key for each item: the lower-cased, trimmed email from the CSV row, or else the
   email of the contact the item points to.
2. Number the items that share a key by `seq`, using `row_number() OVER (PARTITION BY key ORDER BY seq)`.
3. Mark every item after the first as `skipped`, with the reason `duplicate email, first seen at row N`,
   and add them to `skipped_count` in the same transaction.

The rest already works. Batches only pick up items without a status, so skipped entries are never
processed or charged to the rate limit, and they appear under `GET /bulk-actions/{id}/logs?status=skipped`.

**Why not in the workers.** Duplicates can land in different batches on different workers. Catching them
there needs shared state, such as a Redis set, and that set has to survive retries and crashes. In the
planner it is a single transaction over data that is already in Postgres.

**Choices to confirm with a product owner.**

- *First or last entry wins?* First is proposed, because it matches "skip duplicates". For a CSV of
  corrections, last may be more useful.
- *Entries without an email* are never treated as duplicates of each other.

**Cost.** One sort over the action's items, up to 1M rows, once per action.

**Tests.** Duplicates in the same batch and in different batches; case and whitespace differences; missing
emails; re-running the planner; counts adding up to the total.

## Scheduled actions

**Goal.** Create an action now and have it run at a given time.

**Request.** An optional `scheduledAt` on create: ISO 8601 with a time zone, in the future, and at most
a fixed time ahead, for example 90 days. The action is stored with a new status, `scheduled`.

**What starts it.** Postgres holds the schedule, and a short loop in the workers starts whatever is due:

1. Every few seconds, select due rows with
   `status = 'scheduled' AND scheduled_at <= now() ... FOR UPDATE SKIP LOCKED`.
2. Change them to `queued` and commit.
3. Queue the plan job, which has a fixed id, so queueing twice does nothing.

If a worker dies between steps 2 and 3, the existing reconciler finds a `queued` action without a job and
queues it. No new recovery code is needed.

**Why not a delayed BullMQ job.** It is less code, but the schedule would then live only in Redis. Losing
Redis would lose every scheduled action, and moving or cancelling one would mean changing two systems in
step. The delay could still be added later as an optimisation for precise start times.

**When targets are chosen.** When the action starts, not when it is created. A filter such as
`status = lead`, scheduled for Monday, should mean Monday's leads. The API documentation must say so.

**Cancel and reschedule.** The cancel endpoint accepts `scheduled` and closes the action immediately.
Rescheduling is `PATCH /bulk-actions/{id}` with a new time, allowed only while the status is `scheduled`.

**Index.** A partial index on `scheduled_at WHERE status = 'scheduled'` keeps the check cheap however many
finished actions there are.

**Many actions at the same minute.** "9:00" will be popular. Per-account rate limits already stop one
account from taking over, and different accounts' batches share the queue.

**Tests.** Not started early; started once with several workers; cancelled before its time; due while all
workers were down; invalid and past times rejected.
