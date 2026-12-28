-- Day 6: exactly-once effects.
-- attempts: one row per provider call we START (written in the claim transaction).
--   An attempt that never finishes = we may have paid the provider for nothing -> reconciliation marks it 'orphaned'.
-- usage_ledger: what we bill the tenant. Written in the SAME transaction as the result and status = 'done'.
--   PRIMARY KEY (job_id) is the safety net: even a buggy second write cannot bill a job twice.
CREATE TABLE IF NOT EXISTS attempts (
    job_id      bigint NOT NULL REFERENCES jobs(id),
    attempt     int    NOT NULL,                    -- = jobs.attempts at claim time
    worker_id   text   NOT NULL,
    started_at  timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    outcome     text CHECK (outcome IN ('done', 'retry', 'dead', 'orphaned')),
    error       text,
    PRIMARY KEY (job_id, attempt)
);
CREATE INDEX IF NOT EXISTS attempts_open_idx ON attempts (started_at) WHERE finished_at IS NULL;

CREATE TABLE IF NOT EXISTS usage_ledger (
    job_id        bigint PRIMARY KEY REFERENCES jobs(id),   -- one charge per job, ever
    tenant        text   NOT NULL,
    input_tokens  int    NOT NULL,
    output_tokens int    NOT NULL,
    cost_micros   bigint NOT NULL,                          -- $1/M input + $3/M output tokens, in micro-dollars
    created_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS usage_ledger_tenant_idx ON usage_ledger (tenant);
