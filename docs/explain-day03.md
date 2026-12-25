# Claim query plans at 1M rows (Day 3)

Table: 1,000,000 jobs = 900K `done` (lowest ids) + 1K `running` + 99K `pending`. `VACUUM ANALYZE` first.
Command: `EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) <query>`. Postgres 16, Docker on a laptop, warm cache.

| Claim | Plan | Rows removed by filter | Buffers | Time |
|---|---|---|---|---|
| A: `status='pending'` + partial index | Index Scan `jobs_pending_idx` | 0 | 5 | **0.067 ms** |
| B: `pending OR (running AND leased_until < now())` | Index Scan `jobs_pkey` + Filter | 901,000 | 12,708 | 134 ms |
| C: `status='pending'`, partial index dropped | Index Scan `jobs_pkey` + Filter | 901,000 | 12,708 | 103 ms |
| Reaper: `running AND leased_until < now()` | Index Scan `jobs_running_lease_idx` | 0 | 1 | 0.018 ms |

**Why B is as slow as C:** the partial index holds only pending rows. B may also return running rows, which
aren't in it, so the planner can't use it and falls back to walking the primary key from id 1.
Rule: a partial index is usable only when the query's WHERE *implies* the index's WHERE.

**Decision:** keep the claim pending-only; expired leases are handled by a separate reaper with its own index.

## Plan A (fast)
```
Limit (actual time=0.044..0.045 rows=1 loops=1)
  Buffers: shared hit=5
  ->  LockRows
        ->  Index Scan using jobs_pending_idx on jobs (actual time=0.015..0.015 rows=1 loops=1)
              Filter: (status = 'pending'::text)
              Buffers: shared hit=3
Execution Time: 0.067 ms
```

## Plan B (slow)
```
Limit (actual time=134.208..134.209 rows=1 loops=1)
  Buffers: shared hit=12708
  ->  LockRows
        ->  Index Scan using jobs_pkey on jobs (actual time=134.194..134.194 rows=1 loops=1)
              Filter: ((status = 'pending'::text) OR ((status = 'running'::text) AND (leased_until < now())))
              Rows Removed by Filter: 901000
              Buffers: shared hit=12706
Execution Time: 134.220 ms
```
