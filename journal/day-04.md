# Day 4: Retries without storms (notes)

**Date:** 26 Dec 2026 · **Build:** mock LLM provider, retry policy + tests, durable retries (`run_at`), DLQ, retry-storm benchmark

---

## 1. Warm-up fix: transaction vs batching (asked twice, now solid)

| Approach | Round trips | Commits (fsync) |
|---|---|---|
| Naive autocommit, 10K INSERTs | 10,000 | 10,000 |
| One transaction, 10K INSERTs | 10,000 | **1** |
| Batched (unnest / COPY) | **1** | 1 |

**Transaction** = *when* you commit (fewer fsyncs). **Batching** = *how many messages* you send (fewer round trips).

## 2. What to retry

| Response | Retry? | Why |
|---|---|---|
| 429 rate limited | yes | transient |
| 5xx (503) | yes | transient |
| timeout / connection error | yes, carefully | **ambiguous**: the call may have succeeded and been billed |
| other 4xx (400) | **no** | your request is wrong, so it fails every time |

## 3. When to retry: backoff + jitter
- A fixed wait or plain doubling keeps clients **in lockstep**: the spikes just get further apart.
- **Full jitter:** `sleep = uniform(0, min(cap, base * 2**attempt))`. Base 1, cap 30: attempt 3 → 0–8 s, attempt 10 → 0–30 s.
- **The cap** stops waits growing without limit. **max_attempts** sends a job to the DLQ eventually.

## 4. Relay design
- `worker/retry.py`: `classify(status)` → ok / retry / fatal; `Policy.next_step(status, attempt)` → (kind, delay). 4 unit tests.
- **Durable retry:** a failed job → `pending` with `run_at = now() + backoff`. The worker isn't blocked and the retry survives a crash.
- Claim = `status='pending' AND run_at <= now() ORDER BY run_at, id`, with index `jobs_ready_idx (run_at, id) WHERE status='pending'` (the index must match the query).
- **DLQ:** `WITH d AS (UPDATE jobs SET status='dead' ... RETURNING ...) INSERT INTO dlq SELECT ... FROM d`. One statement, so it's atomic.
- Every transition is guarded by `worker_id = me` (from Day 3).

## 5. Random failures (measured)
43% of calls fail (30% 429 + 10% 503 + 3% hang), 3,000 jobs, 6 attempts:
- 2,986 done and **14 in the DLQ**, all with 6 attempts. Expected 3000 × 0.43⁶ ≈ **19**.
- Attempts shrink by about 0.43× each step: 1,677 → 782 → 309 → 133 → 53 → 32.
- A 400 (oversized prompt) went to the DLQ on **attempt 1**.
- Choosing max_attempts: 3 → 8% dead (~240 jobs); 6 → 0.6% (~19).

## 6. Retry storm (measured)
Provider limit 200 req/s, 3,000 jobs at once, 500 workers, base 0.5 s, 6 attempts.

| Jitter | Calls | Wasted | Peak | DLQ |
|---|---|---|---|---|
| none | 8,276 | 64% | 929/s | 0 |
| full | 9,906 | 70% | 968/s | 50 |

- No jitter: **synchronised waves** (~14 s, ~23 s) with the provider idle in between.
- Full jitter: smooth, with served traffic flat on the limit.
- **Neither reduced the overload** (~900/s for 10 s). **Backoff delays a job, not a worker.** After a 429 the worker grabs the next job, so total load ≈ number of workers.
- The textbook result assumes each client has one request and waits. A queue backlog breaks that assumption.
- Fix: a global brake, either a **token bucket** (Day 8) or **adaptive concurrency / AIMD** (Week W2).
- Full jitter's 50 DLQ jobs: shorter average waits brought retries back *during* the overload, so they used up their attempts there.

## 7. Side finding: measure every layer
- httpx managed **~110 req/s** at 64 concurrent requests in one process (more concurrency gave *less* throughput). 4 processes × 16 gave 616/s, which proved the server was fine.
- aiohttp: **~2,500 req/s** at any concurrency, so the worker uses aiohttp.
- On Windows, use `127.0.0.1` rather than `localhost`, which tries IPv6 first.

## Teach-back (your words)
> When a batch of jobs hits 429, jitter spreads their retries across a time window, so the provider doesn't see synchronised peaks. It isn't enough to protect the provider in Relay: when a worker hits a 429 it puts that job back and immediately picks another one, which gets a 429 again, so the total load stays at roughly one request per worker no matter how long each job waits. (Fix: a global brake, either a token bucket on Day 8 or adaptive concurrency.)

## I can now explain
Why jitter matters more than the backoff curve, why a queue also needs a global rate limit, and when a job should go to the DLQ rather than retry forever.

## Recall
1. Which errors should you retry, and which not?
2. What does full jitter compute?
3. Why must retries have a cap and a max-attempts budget?
4. What would a retry storm look like on your chart?
5. Why didn't backoff stop the overload in Relay?

---
1. Retry 429, 5xx and timeouts (timeouts carefully, because they're ambiguous). Don't retry other 4xx.
2. `uniform(0, min(cap, base * 2**attempt))`.
3. Without a cap the waits grow without bound. Without a budget, a permanently broken job retries forever and wastes calls; it should go to the DLQ for a human to look at.
4. Synchronised spikes above the limit, with idle gaps in between (the no-jitter chart).
5. Backoff applies per job. Workers immediately claim other jobs, so load ≈ number of workers. It needs a global rate limit.
