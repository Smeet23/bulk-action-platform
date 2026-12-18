-- Field whose repeated values are skipped within one action, e.g. 'email'. NULL = off.
ALTER TABLE bulk_actions ADD COLUMN IF NOT EXISTS dedupe_by TEXT;
