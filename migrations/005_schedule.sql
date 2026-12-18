-- An action with a start time waits in status 'scheduled' until a worker starts it.
ALTER TABLE bulk_actions ADD COLUMN IF NOT EXISTS scheduled_at TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS bulk_actions_due_idx ON bulk_actions (scheduled_at) WHERE status = 'scheduled';
