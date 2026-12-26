# Day 3: Crash-proof leases (notes)

**Date:** 25 Dec 2026 · **Build:** lease columns, heartbeat, reaper, guarded complete, kill-9 crash test, EXPLAIN at 1M rows

---

## 1. The problem
After TX1 (`pending → running`) a worker can be `kill -9`'d. Nothing ever moves that job again: it's stuck in `running` forever.

## 2. The lease (like the SQS visibility timeout)
A claim is a **timed reservation**:
```sql
UPDATE jobs SET status='running', worker_id=$me, leased_until = now() + interval '10 s', attempts = attempts + 1
WHERE id = (SELECT id FROM jobs WHERE status='pending' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED)
```
A job is up for grabs when: `status='pending' OR (status='running' AND leased_until < now())`.
- Compare the stored deadline with **now()**: 10:00:30 < 10:01:00 means the lease has expired.
- No one *detects* the crash. The dead worker just stops renewing, and the clock runs out.

## 3. Heartbeat
Every lease/3: `UPDATE jobs SET leased_until = now() + L WHERE id=$1 AND worker_id=$me`.
- Alive and slow: it keeps renewing, so the job is never stolen.
- Dead: renewals stop, so the job is free within ≤ L.

| Lease | Recovery | Slow-job risk |
|---|---|---|
| short | fast | stolen → runs twice |
| long | slow | low |
| **short + heartbeat** | fast | none |

## 4. The `worker_id = me` guard
w7 pauses for 40 s (GC or network). Its lease expires, w9 claims the job, then w7 wakes up.
- Without the guard, w7's heartbeat or complete still matches the row, so two owners both finish the job.
- With the guard, `UPDATE 0` tells w7 it **lost the lease**, and it abandons the job.

## 5. Reaper vs putting OR in the claim
Reaper (every 1 s): `UPDATE jobs SET status='pending', worker_id=NULL WHERE status='running' AND leased_until < now()`.
The claim stays `status='pending'` so it keeps the partial index (see §7).

## 6. Crash test (measured)
100K jobs, 4 procs × 64 coroutines, 200 ms jobs, lease 10 s, reaper 1 s, hard kill every 5 s.

| Kills | Lost | Orphaned | Recovery p50 / max | Bound | Throughput |
|---|---|---|---|---|---|
| 20 | **0** | 934 | 10.5 / 11.0 s | 10 + 1 = 11 s | 966 jobs/s |

- **Why p50 ≈ 10.5 and not spread out:** 200 ms jobs finish before the first heartbeat (3.3 s), so every lease is still the original one, set ≤ 0.2 s before the kill. Recovery ≈ (10 − ≤0.2) + (0–1 s reaper delay).
- Recovery ≈ **time left on the lease + reaper interval**.
- 910 jobs ran twice (attempts = 2). That's harmless with `sleep`, but with a paid API it means **2x cost**. Leases give **at-least-once** execution; Day 6 makes the *effects* exactly-once.
- **p50** = median (half the values are below it); **p99** = 99% are below it. Use percentiles, not averages, because averages hide the slow tail.
- Bug found: on Windows the venv `python.exe` is a launcher, so `Popen.pid` ≠ the worker's `os.getpid()`. Fixed by giving workers explicit names (like pod names).

## 7. EXPLAIN at 1M rows (900K done)

| Claim | Plan | Rows removed | Buffers | Time |
|---|---|---|---|---|
| pending + partial index | Index Scan `jobs_pending_idx` | 0 | 5 | **0.067 ms** |
| pending OR expired | Index Scan `jobs_pkey` + filter | 901,000 | 12,708 | 134 ms |
| pending, no partial index | Index Scan `jobs_pkey` + filter | 901,000 | 12,708 | 103 ms |
| reaper | Index Scan `jobs_running_lease_idx` | 0 | 1 | 0.018 ms |

- **BUFFERS** = 8 KB pages touched (hit = cache). The honest measure of work.
- **A partial index is usable only when the query's WHERE implies the index's WHERE.** `pending OR running…` doesn't, because running rows aren't in the index, so the planner walks the pkey.
- Adding a status (e.g. `retry_wait`) means updating the partial index to match: `WHERE status IN ('pending','retry_wait')`.

## Key numbers
- Recovery ≤ 11 s (lease 10 + reap 1), 0 lost across 20 kills.
- Claim at 1M rows: 0.067 ms vs 103 ms (~1,500x), 5 vs 12,708 pages.

## Teach-back (your words)
> A crashed worker's job isn't lost because its claim is a lease: once the lease runs out, the reaper puts it back to pending and another worker takes it. A longer lease means slower recovery, since nobody can take the job until the lease expires. If the lease is too short, a slow but healthy job's lease expires mid-call and two workers end up running the same job (double cost). The fix is a short lease plus a heartbeat that keeps renewing it while the worker is alive.

## I can now explain
Why a crashed worker's job isn't lost, and how the lease length trades recovery speed against duplicate work.

## Recall
1. What goes wrong if the lease is shorter than a slow job?
2. Why does a partial index help a queue table specifically?
3. What does `BUFFERS` in EXPLAIN tell you?
4. What does a heartbeat protect against?
5. Why `WHERE worker_id = me` on heartbeat and complete?

---
1. It expires mid-job, another worker claims it, and the job runs twice (duplicate cost). Fix: heartbeat, plus idempotency (Day 6).
2. Done rows pile up at low ids. The partial index holds only pending rows, so the claim reads ~5 pages, not 12K.
3. Pages (8 KB) touched: hit = cache, read = disk. A measure of work.
4. A slow but healthy worker getting its job stolen when the lease runs out.
5. So a worker that lost its lease (pause → reclaimed) can't extend or finish someone else's job; `UPDATE 0` tells it to stop.
