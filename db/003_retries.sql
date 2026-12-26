-- Day 4: durable retries with backoff + dead-letter queue.
ALTER TABLE jobs DROP CONSTRAINT IF EXISTS jobs_status_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_check CHECK (status IN ('pending','running','done','dead'));
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS run_at     timestamptz NOT NULL DEFAULT now();  -- "not before"
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS last_error text;

-- Claim is now: status='pending' AND run_at <= now() ORDER BY run_at. Index must match.
DROP INDEX IF EXISTS jobs_pending_idx;
CREATE INDEX IF NOT EXISTS jobs_ready_idx ON jobs (run_at, id) WHERE status = 'pending';

CREATE TABLE IF NOT EXISTS dlq (
  job_id     bigint PRIMARY KEY REFERENCES jobs(id),
  tenant     text NOT NULL,
  payload    jsonb NOT NULL,
  attempts   int NOT NULL,
  last_error text,
  failed_at  timestamptz NOT NULL DEFAULT now()
);
