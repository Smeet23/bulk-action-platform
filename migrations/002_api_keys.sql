-- API keys map a caller to the one account it may act for. Only the SHA-256 of
-- a key is stored: keys are 256-bit random values, so a fast hash is enough.
CREATE TABLE IF NOT EXISTS api_keys (
    key_hash    TEXT        PRIMARY KEY,
    account_id  TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at  TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS api_keys_account_idx ON api_keys (account_id);
