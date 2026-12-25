# Day 2: Many hands (notes)

**Date:** 25 Dec 2026 · **Build:** async worker (N coroutines, shared pool), claimer → bounded queue → executors, concurrency benchmark

---

## 1. Little's Law
> **in flight = throughput × latency** (so **throughput = in flight ÷ latency**)

- 1 worker, 200 ms per job: max **5 jobs/s**. While it waits for the LLM, the CPU is idle.
- For 100 jobs/s at 200 ms: 100 × 0.2 = **20 jobs in flight**.
- For 5,000 jobs/s: **1,000 in flight**.
- Works for anything: workers, connections, threads, queue slots.

## 2. Processes vs threads vs asyncio

| | Processes | Threads | asyncio coroutines |
|---|---|---|---|
| What | separate programs | OS threads in one process | tasks taking turns on **one thread** |
| Cost | ~30 MB each | ~8 MB stack | ~2 KB |
| Parallel Python? | **yes** (multiple cores) | **no** (the GIL) | **no** (one thread) |
| Use for | **CPU-bound** (PDF parsing, images) | blocking I/O libraries | **I/O-bound**: thousands of waits |

- **GIL:** only one thread runs Python bytecode at a time. It blocks CPU parallelism, not I/O waiting.
- **Concurrency** = *dealing with* many things (one chef, 20 pots). **Parallelism** = *doing* many at once (4 chefs).
- `await` gives up the thread, so another coroutine runs while this one waits.
- Relay design: **P processes × N coroutines**.

## 3. Never hold a transaction open across a network call

The Day 1 loop held the transaction (lock + connection) during the work. With a 200 ms LLM call:
- **A transaction lives on exactly one connection**, so 64 coroutines need 64 connections, idle while the LLM thinks.
- Long transactions **hold locks longer** and **block VACUUM** (dead rows can't be cleaned, so bloat).
- Commit cost does **not** grow with transaction length (one WAL flush either way).

**Fix: two short transactions, with no transaction and no connection held during the LLM call:**
```
TX1: claim, status 'pending' → 'running'   (~3 ms)
     call LLM                               (200 ms)
TX2: status → 'done', attempts + 1          (~3 ms)
```
```sql
-- TX1 as ONE statement (one round trip, atomic lock + status change)
UPDATE jobs SET status = 'running'
WHERE id = (SELECT id FROM jobs WHERE status = 'pending'
            ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED)
RETURNING id, payload;
```

**What stops a second claim after TX1 commits?** **Not** `SKIP LOCKED`: the lock is gone after commit. The **status change** protects it: `WHERE status = 'pending'` no longer matches, and the row leaves the partial index.

| Mechanism | Protects during |
|---|---|
| `FOR UPDATE SKIP LOCKED` | the few ms inside TX1 (two claimers at the same instant) |
| status `'running'` | the 200 ms after TX1 |

**Open problem (Day 3):** a worker crashes after TX1, so the job stays `'running'` forever (orphan). Fixed with leases.

## 4. Connections and pools
- Postgres = **one OS process per connection** (~5–10 MB). `max_connections` defaults to **100**; connection 101 gets `FATAL: too many clients`.
- A pool is **per process** (it lives in that process's memory): 6 worker processes × pool 10 + API pool 10 = **70**.
- Little's Law for connections: connections busy = claims/s × hold time. At 300 jobs/s × ~10 ms that's about **3**, so a pool of 10 is plenty.
- Many processes × pools can exceed the limit, which is why **PgBouncer** exists (Day 10).

## 5. Measured: throughput vs concurrency (1 process, pool 10, 200 ms latency)

| Coroutines | jobs/s | Ideal (c ÷ 0.2) | Efficiency |
|---|---|---|---|
| 1 | 4.6 | 5 | 92% |
| 4 | 18.5 | 20 | 93% |
| 16 | 71.2 | 80 | 89% |
| 64 | 280.8 | 320 | 88% |
| 256 | 748 first run, **~1,030 on re-runs** | 1,280 | 58–85% |

- Little's Law holds up to 64. **64 coroutines with a 200 ms wait (281 jobs/s) beat Day 1's worker with no wait (202 jobs/s).**
- **Hypothesis "pool too small": rejected.** Pools of 10, 20 and 40 all gave ~1,030 jobs/s.
- **Benchmarks are noisy:** 748 vs 1,030 for the same config. Repeat each point 3–5 times and report the median.
- The remaining gap: 2 DB round trips per job, Windows `asyncio.sleep` waking up to ~15 ms late, and Python at ~60% of one core. Past ~1,000 jobs/s per process, add **processes**.

**Sizing example (5,000 jobs/s):** 1,000 in flight. Each process tops out at ~1,000/s, so use **≥5 processes (6–8 for headroom) × ~170 coroutines**; DB: 6 × 10 = 60 connections ≤ 100 ✅. (2 × 500 has the right in-flight count, but each process would need 2,500/s, above its ceiling.)

## 6. Backpressure: the bounded queue
```
claimer ──► asyncio.Queue(maxsize=8) ──► 64 executors ──► LLM
```
- **Unbounded queue + fast producer:** memory grows until OOM, latency grows, other workers starve, and a crash orphans thousands of claimed jobs.
- **Bounded:** `await queue.put()` **blocks when full**, so the producer slows to the consumer's speed. **That's backpressure.** (Same idea as TCP flow control and Kafka consumers.)
- **The backlog belongs in Postgres** (durable, visible, shared), not in memory.

**Queue sizing:**
> **queue size = consumer rate × longest producer stall to hide**

- 64 executors ÷ 0.2 s = ~300 jobs/s (one needed every ~3 ms).
- Hide a 25 ms claimer hiccup: 300 × 0.025 = 7.5, so **8**.
- 128 executors: 640/s × 0.025 = **16**.
- 300 and 308 are **rates (jobs/s)**; 8 is a **capacity (jobs)**. A queue of 300 = 1 s of backlog in memory.
- Relay's claimer ≈ executor speed, so the queue is usually near empty (p50 wait 0.1 ms). The 8 slots exist for hiccups (p99 54 ms). To go faster, make the claimer faster (batch claims, Day 10), not the queue bigger.

**Measured (64 executors):**

| maxsize | jobs/s | Queue wait p50 | p99 | Held in memory at stop |
|---|---|---|---|---|
| **8** | 308 | **0.1 ms** | 54 ms | **1** |
| 600 | 336 | 102 ms | 233 ms | 73 |

Same throughput, 1,000x worse latency, 73x more orphans.

**Rule:** the smallest buffer that keeps consumers busy. Too small: consumers idle. Too big: waits and orphans grow while throughput stays flat.

---

## Ops gotcha
Docker Desktop restarted overnight and the containers stopped. A WSL Ubuntu listener then answered `localhost:5432` and rejected our password. Fix: `docker compose up -d`, and check `docker compose ps` first when the DB "breaks".

## Key numbers
- 64 coroutines: **281 jobs/s** at 200 ms latency (88% of ideal)
- 256 coroutines: **~1,030 jobs/s** (1 process, pool 10)
- Bounded queue 8 vs 600: same throughput, p50 wait 0.1 ms vs 102 ms

## I can now explain
Concurrency vs parallelism, why asyncio helps I/O-bound LLM calls but not CPU-bound work, and why queues must be bounded.

## Teach-back (your words)
> If a teammate asked why we split the claim and the completion into two transactions and bounded the queue, I'd say…
>
> We split claim and complete into two short transactions so nothing is held open during the 200 ms LLM call: an open transaction pins a pool connection (pool 10 → max 50 jobs/s), holds the row lock 200x longer than needed, and blocks VACUUM. After TX1 commits the lock is gone; what stops a second worker taking the job is the status change to 'running' (SKIP LOCKED only protects during the claim). We keep the claimer→executor queue small (8, not 600) so jobs don't pile up inside one process: piled-up jobs just wait (p50 102 ms vs 0.1 ms, same throughput), are stuck if that process crashes, and can't be taken by an idle worker in another process, while unclaimed they stay in Postgres where any free worker can grab them.

## Recall questions
1. State Little's Law. How many jobs must be in flight for 500 jobs/s at 200 ms?
2. What does the GIL block, and what does it not block?
3. Why must a transaction never stay open across the LLM call? (2 reasons)
4. After TX1 commits, what stops another worker claiming the same job?
5. What is backpressure, and how does a bounded queue create it?
6. How do you size the queue? Calculate it for 64 executors × 200 ms hiding a 25 ms stall.
7. 6 worker processes with pool 10 each, plus an API pool of 10: how many Postgres connections?

<details><summary>Answers</summary>

1. in flight = throughput × latency, so 500 × 0.2 = 100.
2. It blocks parallel execution of Python bytecode across threads. It doesn't block I/O waiting: threads and coroutines waiting on network or disk let others run.
3. It ties up one connection per in-flight job (exhausting max_connections), and it holds locks and blocks VACUUM.
4. The status changed to 'running', so `WHERE status='pending'` no longer matches (the lock is already gone).
5. A slow consumer slowing a fast producer: `put()` blocks when the queue is full.
6. Consumer rate × stall: 320/s × 0.025 ≈ 8.
7. 6 × 10 + 10 = 70 (pools are per process).
</details>
