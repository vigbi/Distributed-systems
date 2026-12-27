-- Day 5: results, written in the same statement as status = 'done'.
CREATE TABLE IF NOT EXISTS results (
  job_id        bigint PRIMARY KEY REFERENCES jobs(id),
  output        text NOT NULL,
  input_tokens  int NOT NULL,
  output_tokens int NOT NULL,
  latency_s     double precision NOT NULL,   -- created_at -> done (end to end)
  created_at    timestamptz NOT NULL DEFAULT now()
);
