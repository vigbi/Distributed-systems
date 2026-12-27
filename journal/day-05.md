# Day 5: ⭐ BOSS 1, Relay v0.1 (notes)

**Date:** 27 Dec 2026 · **Build:** results table, GET /jobs/{id}, Prometheus metrics, full stack in Docker Compose, Grafana dashboard, `demo.py`, architecture diagram, tag `v0.1`

---

## 1. Result + done in ONE transaction

| Two transactions, order | Crash in between | Outcome |
|---|---|---|
| save result → set done | job still running → re-run | 2nd LLM call + **duplicate result** |
| set done → save result | job done, never re-runs | **result lost forever** |

One transaction (one statement here: `WITH j AS (UPDATE ... RETURNING) INSERT INTO results ...`) is **all or nothing**.
A crash before commit leaves neither, so the job retries cleanly. The leftover cost (a 2nd LLM call) is Day 6.
Rule: **state that must agree goes in one transaction.**

## 2. Percentiles
Sort the latencies. **pXX = the value XX% of requests beat.**
- p50 = median (the typical request); p99 = only 1 in 100 is slower (the tail).
- An average hides the tail: p99 = 4 s on 10K jobs means 100 users waited 4+ s.

## 3. Histograms
A set of **counters, one per range** ("bucket"). Prometheus stores them cumulatively: `le` = "≤".

| le | count |
|---|---|
| 1 s | 980 |
| 3 s | 995 |
| 10 s | 1,000 |

p99 = the bucket where the count first reaches 990 → **1–3 s**. Approximate: you know the bucket, not the exact value.

**Why histograms:** you **can't average p99s** across workers. One unlucky worker can own all the slowest jobs, so the true p99 can be anywhere. **Bucket counts add**, so: `histogram_quantile(0.99, sum by (le) (rate(x_bucket[1m])))`.

## 4. Four golden signals (Google SRE) → dashboard panels
- **Latency:** job e2e p50/p99, claim p99, provider call p99
- **Traffic:** job attempts/s by outcome
- **Errors:** provider calls by code, failure ratio
- **Saturation:** queue depth (pending/running), age of the oldest ready job

## 5. The stack (`docker compose up`, or `python demo.py`)
Postgres (runs `db/001…004` on first start) · mock LLM · API · **4 worker containers × 64 coroutines** · Prometheus (finds every worker via Compose DNS) · Grafana (provisioned dashboard, no login).
- **Bug caught:** in containers every process is often pid 1, so worker ids would collide and break the `worker_id = me` guard. Fixed: `hostname-pid`.
- A stopped mock showed up as `timeout`, not "connection refused": on Windows, connecting to a closed local port retries for ~2 s, longer than our 2 s timeout.

## 6. v0.1 results (measured)
10,000 jobs; mock: 10% 429, 5% 503, 1% hang, ~200 ms median.

| Throughput | e2e p50 | e2e p99 | Retries | DLQ | Lost |
|---|---|---|---|---|---|
| 426 jobs/s | 7.7 s | 14.5 s | 1,899 | 0 | 0 |

- **e2e = wait + work.** All 10K arrive at once and drain in 23.5 s, so the typical job waits about half of that. With 30K jobs, p99 → 58 s.
- **Bottleneck (docker stats):** mockllm **96%** (one Python process = one core), db 128%, workers ~50%. Our *fake provider* caps Relay. Day 10 measures this properly.

## Teach-back (your words)
> A job is inserted by the API, then claimed by a worker (with a lease), which sends it to the LLM and waits for the response; the response is stored in the DB together with status 'done'. It can fail for various reasons: timeout, server down (5xx), or too many requests (429). Those go back to pending with a jittered backoff, a 400 or the 6th failure goes to the DLQ, and if the worker itself dies the lease expires and the reaper frees the job. We watch p99 rather than the average because the average hides the slow requests; p99 shows how long the slowest 1% waited, so we know what to optimise.
>
> _(Added by tutor to your answer: who inserts the job, the lease, and what happens after each kind of failure.)_

## I can now explain
The full request path, and why p99 rather than the average is the number to watch.

## Recall
1. Name the four golden signals.
2. Why can't you average percentiles across instances?
3. Draw Relay from memory: which component owns retries?
4. What is your current bottleneck guess?

---
1. Latency, traffic, errors, saturation.
2. The p99s don't say how many slow requests each instance had. Sum histogram buckets, then compute the quantile.
3. The worker: it classifies the response and reschedules (`run_at`) or sends the job to the DLQ. The API only inserts.
4. The mock provider (one process at ~96% CPU). Next suspect: Postgres at ~130%.
