-- Day 3: leases. A claim is a timed reservation, renewed by heartbeats.
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS worker_id    text;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS leased_until timestamptz;

-- Reaper scans only running rows, by deadline.
CREATE INDEX IF NOT EXISTS jobs_running_lease_idx ON jobs (leased_until) WHERE status = 'running';
