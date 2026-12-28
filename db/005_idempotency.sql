-- Day 6: client idempotency keys for POST /jobs.
-- The PRIMARY KEY is the atomic check-and-insert: a second request with the same key
-- either waits for the first transaction (then sees it) or fails, never inserts twice.
CREATE TABLE IF NOT EXISTS idempotency_keys (
    key          text PRIMARY KEY,
    request_hash text NOT NULL,          -- same key + different body = client bug -> 422
    response     jsonb,                  -- what we answered the first time (replayed on retry)
    created_at   timestamptz NOT NULL DEFAULT now()
);
