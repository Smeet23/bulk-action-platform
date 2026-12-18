-- A client that retries a create with the same Idempotency-Key gets the original
-- action back. request_hash detects a key reused for a different request.
ALTER TABLE bulk_actions ADD COLUMN IF NOT EXISTS idempotency_key TEXT;
ALTER TABLE bulk_actions ADD COLUMN IF NOT EXISTS request_hash TEXT;
CREATE UNIQUE INDEX IF NOT EXISTS bulk_actions_idempotency_uq
    ON bulk_actions (account_id, idempotency_key) WHERE idempotency_key IS NOT NULL;
