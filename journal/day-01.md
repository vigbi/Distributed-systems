# Day 1: Hello, queue (notes)

**Date:** 23–24 Dec 2026 · **Build:** Postgres job queue, batch-insert API, single worker

---

## 1. Row locks: `FOR UPDATE` vs `SKIP LOCKED`

**Problem (race condition):** two workers run `SELECT ... WHERE status='pending' LIMIT 1` at the same time. Both see the same row, so the job runs twice.

| Query | Row lock? | What other workers do |
|---|---|---|
| `SELECT ...` | none | never block (MVCC: readers see a snapshot) |
| `SELECT ... FOR UPDATE` | exclusive, until COMMIT | **wait** on the same row, so all workers are serialised |
| `SELECT ... FOR UPDATE SKIP LOCKED` | exclusive, until COMMIT | **skip** the locked row and take the next one |

- **MVCC:** Postgres keeps several row versions, so a plain SELECT takes no lock. That's why two workers can both see job 1 as pending.
- **Trade-off of SKIP LOCKED:** you lose **strict FIFO**. Claim order is roughly FIFO, but completion order isn't, and skipped jobs are taken later.
- Keep claim and complete transactions **short**: long transactions hold locks and block VACUUM.

## 2. The `jobs` table

```sql
CREATE TABLE jobs (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant      text        NOT NULL,
  status      text        NOT NULL DEFAULT 'pending'
              CHECK (status IN ('pending', 'running', 'done')),
  payload     jsonb       NOT NULL,
  attempts    int         NOT NULL DEFAULT 0,
  created_at  timestamptz NOT NULL DEFAULT now()
);
```

| Choice | Why |
|---|---|
| `bigint` identity | `int`/`serial` overflows at ~2.1B; identity is the SQL-standard auto-increment |
| `jsonb` not `json` | binary: faster to query, indexable (`json` = raw text, re-parsed on every read) |
| `CHECK` vs enum | both stop typos; `CHECK` is easier to change later |
| `timestamptz` | stores an absolute moment; `timestamp` silently drops the timezone |
| snake_case | Postgres lowercases unquoted names (`createdAt` becomes `createdat`) |
| `NOT NULL` | `NULL = 'pending'` gives **NULL (unknown)**, not false. `WHERE` keeps only true rows, so a NULL-status job is never picked up and is **silently lost** |

## 3. Bulk inserts: why batching wins

**Costs paid on every statement:**
1. Network round trip
2. Parse + plan
3. Commit = WAL flush to disk (`fsync`), once per transaction

| Method | Round trips | Commits | Measured (100K rows) |
|---|---|---|---|
| naive, autocommit | 100K | 100K | 396 rows/s (~252 s) |
| naive, one transaction | 100K | **1** | 1,616 rows/s (~62 s) |
| `executemany` | pipelined | 1 | 51K rows/s (1.9 s) |
| `INSERT ... SELECT FROM unnest(...)` | **1** | 1 | 62K rows/s (1.6 s) |
| `COPY` | streamed | 1 | **286K rows/s (0.35 s)** |

- One transaction removes the **commit** cost. Only batching removes the **round-trip** cost.
- **`unnest`** turns arrays into rows. It goes *inside* an INSERT; it isn't a replacement for INSERT:
  ```sql
  INSERT INTO jobs (tenant, payload)
  SELECT * FROM unnest($1::text[], $2::jsonb[])   -- arrays zipped by position into rows
  RETURNING id;                                    -- returns the new ids
  ```
- **When to use which:**
  - API batch writes that need IDs back or `ON CONFLICT`: `INSERT ... unnest ... RETURNING`
  - Bulk loads and backfills with nothing returned: `COPY` (can't use RETURNING)
  - A single row: `INSERT ... VALUES`

## 4. The worker loop

```sql
-- claim (inside BEGIN)
SELECT id FROM jobs
WHERE status = 'pending'
ORDER BY id
LIMIT 1
FOR UPDATE SKIP LOCKED;

-- complete
UPDATE jobs SET status = 'done', attempts = attempts + 1 WHERE id = $1;
-- COMMIT
```

## 5. Bug found: O(N²) claim, fixed with a partial index

**Symptom:** the worker got slower as it ran (93, then 62 jobs/s). `EXPLAIN (ANALYZE, BUFFERS)` showed:
```
Index Scan using jobs_pkey   Filter: status = 'pending'
Rows Removed by Filter: 56818      ← stepped over every done row
Execution Time: 17.7 ms            ← for one claim
```

**Why:** the primary-key index is sorted by `id` and knows nothing about `status`. Done jobs pile up at the low-id end, and every claim walks past them all.
- Claim *k* skips *k−1* rows, so the total is 0+1+…+(N−1) = N(N−1)/2, which is **O(N²)**.
- Sign of O(N²): doubling N gives about 4x the work, and each operation gets slower over time.

**Fix: a partial index** (an index on a subset of rows):
```sql
CREATE INDEX jobs_pending_idx ON jobs (id) WHERE status = 'pending';
```
- It holds only pending rows. A row leaves the index when it becomes `done`.
- The first entry is always the next job, so each claim is O(log N) and draining N jobs is O(N log N).
- The index stays small: it grows with the backlog, not with history.

**Result:** a steady ~200 jobs/s for the whole run. **1 worker drained 100K jobs in 494.5 s (202 jobs/s).**

## 6. Where the remaining ~5 ms per job goes

Each job takes 4 round trips: BEGIN, claim, update, COMMIT (plus a WAL flush).

| Mode | jobs/s | ms per job |
|---|---|---|
| `synchronous_commit = on` | 186 | 5.4 |
| `synchronous_commit = off` (experiment only: can lose recent commits on a crash) | 326 | 3.1 |

- Commit flush ≈ 2.3 ms (~40%). The other ~3 ms is round trips, which are slow through Docker Desktop's VM on Windows.
- **Lesson:** do more work per round trip. Day 2 adds concurrency (overlapping waits); Day 10 adds batch claiming.

---

## Key numbers
- Inserts: COPY 286K rows/s vs naive 396 rows/s (~700x)
- Worker: 202 jobs/s for 100K jobs (single worker, partial index, Docker on Windows)
- Without the partial index: degrades over time (O(N²))

## I can now explain
What `SKIP LOCKED` does, why plain `FOR UPDATE` serialises workers, and why a queue table needs a partial index on pending rows.

## Teach-back (write in your own words)
> When a worker claims a job it **locks** the row; other workers using `SKIP LOCKED` **skip** it and take the next row. Without `SKIP LOCKED`, every worker **waits** on the same first row until the first one **commits**, so ten workers do the work of one. The primary-key index is sorted by **id** and doesn't know about **status**, so every claim steps past all the **done** rows, which is O(N²) in total. A partial index holds only **pending** rows, so the next job is always the **first entry** (O(log N) per claim).

**Self-check (24 Dec):** 1 ✅ · 2 mostly ✅ (lock released at COMMIT) · 3 partial: missed that the pkey index ignores **status** and that **done** rows are what pile up. Review first tomorrow.

## Recall questions (also in Anki)
1. Two workers run `FOR UPDATE` (no SKIP) on the same first row. What happens?
2. What does `SKIP LOCKED` trade away?
3. Why claim and complete in short transactions?
4. Why must a queue's `status` column be `NOT NULL`?
5. Wrapping 100K inserts in one transaction removes which cost, and which remains?
6. Why did the claim query become O(N²), and what fixes it?
7. Why use `INSERT ... unnest ... RETURNING` instead of COPY for the API?

---
<details><summary>Answers</summary>

1. The second blocks until the first commits, so workers are serialised.
2. Strict FIFO ordering; skipped rows are taken later.
3. Long transactions hold locks and block VACUUM.
4. `NULL = 'pending'` gives NULL, so the job is never matched and silently lost.
5. Removes the per-row commit (WAL flush); 100K round trips and parses remain.
6. The pkey index ignores status, so each claim walks past all done rows (sum 1..N). A partial index `WHERE status='pending'` holds only pending rows.
7. COPY can't return generated IDs or use `ON CONFLICT`; `unnest` is one statement and fast enough for 10K-row batches.
</details>
