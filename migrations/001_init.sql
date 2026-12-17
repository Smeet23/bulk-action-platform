-- Demo CRM entity. Every entity table needs: id (bigint), account_id, updated_at.
CREATE TABLE IF NOT EXISTS contacts (
    id          BIGSERIAL PRIMARY KEY,
    account_id  TEXT        NOT NULL,
    name        TEXT        NOT NULL,
    email       TEXT        NOT NULL,
    age         INTEGER,
    status      TEXT        NOT NULL DEFAULT 'active',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS contacts_account_email_uq ON contacts (account_id, lower(email));
CREATE INDEX IF NOT EXISTS contacts_account_id_idx ON contacts (account_id, id);

-- One row per bulk action. Counters are bumped once per batch, in the same
-- transaction that writes that batch's item outcomes, so they never drift.
CREATE TABLE IF NOT EXISTS bulk_actions (
    id             UUID        PRIMARY KEY,
    account_id     TEXT        NOT NULL,
    entity_type    TEXT        NOT NULL,
    action_type    TEXT        NOT NULL,
    source         TEXT        NOT NULL,            -- 'ids' | 'filter' | 'csv'
    target         JSONB       NOT NULL DEFAULT '{}'::jsonb,
    payload        JSONB       NOT NULL DEFAULT '{}'::jsonb,
    status         TEXT        NOT NULL,            -- queued | running | completed | failed | cancelled
    batch_size     INTEGER     NOT NULL,
    total          INTEGER,                         -- known once planned
    success_count  INTEGER     NOT NULL DEFAULT 0,
    failure_count  INTEGER     NOT NULL DEFAULT 0,
    skipped_count  INTEGER     NOT NULL DEFAULT 0,
    error          TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at     TIMESTAMPTZ,
    completed_at   TIMESTAMPTZ,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS bulk_actions_list_idx ON bulk_actions (created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS bulk_actions_account_idx ON bulk_actions (account_id, created_at DESC);
CREATE INDEX IF NOT EXISTS bulk_actions_status_idx ON bulk_actions (status, created_at DESC);

-- Work list AND per-entity log. The target set is snapshotted here at plan
-- time; a batch is the seq range [n*batch_size, (n+1)*batch_size).
-- status IS NULL means "not processed yet" — the idempotency guard.
CREATE TABLE IF NOT EXISTS bulk_action_items (
    action_id     UUID        NOT NULL REFERENCES bulk_actions(id) ON DELETE CASCADE,
    seq           INTEGER     NOT NULL,
    entity_id     BIGINT,                           -- NULL if a CSV row had no usable id
    data          JSONB,                            -- per-row values (CSV); NULL = use action payload
    status        TEXT,                             -- NULL | success | failed | skipped
    reason        TEXT,
    processed_at  TIMESTAMPTZ,
    PRIMARY KEY (action_id, seq)
);
CREATE INDEX IF NOT EXISTS bulk_action_items_log_idx
    ON bulk_action_items (action_id, status, seq) WHERE status IS NOT NULL;
