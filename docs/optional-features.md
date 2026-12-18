# Optional features

| Feature | Status |
|---|---|
| Rate limit per account (10,000 entities a minute) | Built, see [decisions](decisions.md#4-rate-limit-an-exact-rolling-window) |
| Live progress over SSE | Built, see [decisions](decisions.md#5-live-progress-pubsub-for-speed-postgres-for-truth) |
| De-duplication by email | Built, described below |
| Scheduled actions | Built, described below |

## De-duplication by email

**Goal.** Within one bulk action, process each email once. Later entries with the same email are
skipped, and the logs say so.

Two different things can be duplicated, so the design has to name which one it handles:

- **Contacts already in the CRM** cannot share an email within an account. A unique index on
  `(account_id, lower(email))` prevents it today.
- **Entries in one action** can: a CSV may list the same person twice. This is the case that needs work.

**Request.** An optional field on create, in JSON or with a CSV: `"dedupeBy": "email"`. Each entity
definition declares which fields it can be de-duplicated by, so the engine stays entity-agnostic.

**How it works.** In the planner, as one SQL statement, before any batch is queued:

1. Work out the key for each item: the lower-cased, trimmed email from the CSV row, or else the
   email of the contact the item points to.
2. Keep the first item for each key, in input order.
3. Mark the others as `skipped`, with the reason `duplicate email, first seen at seq N`, and count them in
   the same transaction.

Batches only pick up items without a status, so skipped entries are never processed or charged to the rate
limit. They appear under `GET /bulk-actions/{id}/logs?status=skipped`.

**Why not in the workers.** Duplicates can land in different batches on different workers. Catching them
there needs shared state, such as a Redis set, and that set has to survive retries and crashes. In the
planner it is a single transaction over data that is already in Postgres.

**Behaviour to know.**

- The first entry wins. For a CSV of corrections, the last might be more useful; that would be an option.
- A row whose contact does not exist takes no part, so it cannot hide a valid row with the same email.
- A first entry with another invalid value still counts as first: it fails, and later ones are skipped.

**Cost.** One join and sort per action that asks for it: about 2 seconds more planning for 1M rows.

## Scheduled actions

**Goal.** Create an action now and have it run at a given time.

**Request.** An optional `scheduledAt` on create, in JSON or with a CSV: ISO 8601 with a time zone, in the
future and at most 90 days ahead. For example, 22 November at 11:15 pm in India is
`"2027-11-22T23:15:00+05:30"`. The action is stored with the status `scheduled`.

**What starts it.** Postgres holds the schedule. Every two seconds each worker starts what is due:

1. One statement moves due actions from `scheduled` to `queued`. It uses `FOR UPDATE SKIP LOCKED`, so each
   action is claimed by one worker.
2. The plan job is queued. From here it is like any other action.

If a worker dies between the two steps, the reconciler finds a `queued` action without a job and queues it.

**Why not a delayed BullMQ job.** It is less code, but the schedule would then live only in Redis. Losing
Redis would lose every scheduled action, and cancelling one would mean changing two systems in step.

**Behaviour to know.**

- A filter is evaluated when the action starts, not when it is created. `status = lead`, scheduled for
  Monday, means Monday's leads. Ids and CSV rows are fixed at creation.
- If every worker is down at the start time, the action starts when one is back.
- Cancelling a `scheduled` action closes it immediately. To move one, cancel it and create it again.
- The time is checked only for new requests. A retry with the same `Idempotency-Key` still returns its
  action after the start time has passed.

**Cost.** A partial index on `scheduled_at WHERE status = 'scheduled'` keeps the check cheap however many
finished actions there are. An action can start about two seconds late.
