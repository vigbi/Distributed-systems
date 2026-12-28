# Relay

A durable, multi-tenant LLM batch-job platform built on PostgreSQL (`FOR UPDATE SKIP LOCKED`), with leases, retries, exactly-once effects, rate limiting and fair scheduling. Built day by day; every number below comes from a script in this repo.

## Quick start (v0.1)

```bash
python -m venv .venv && .venv/Scripts/activate      # Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt matplotlib
python demo.py                                      # builds + starts everything, runs 10K jobs, prints results
```
Live dashboard: http://localhost:3000 (Grafana, no login) · API: http://localhost:8000/docs · Prometheus: http://localhost:9090

## Architecture

```mermaid
flowchart LR
    C[Client] -- "POST /jobs (batch)<br/>GET /jobs/{id}" --> API[API<br/>FastAPI]
    API -- "INSERT ... unnest" --> PG[(Postgres<br/>jobs · results · dlq)]
    subgraph W["Workers: 4 containers x 64 coroutines"]
      direction TB
      CL[claim<br/>SKIP LOCKED + lease] --> CALL[call provider<br/>timeout 2 s]
      CALL --> DEC{result?}
      HB[heartbeat<br/>renews lease]
      RP[reaper<br/>expired leases to pending]
    end
    PG <-- "claim / heartbeat / reap" --> W
    CALL -- HTTP --> LLM[LLM provider<br/>mock: 429 · 503 · hangs]
    DEC -- "ok: done + result<br/>(one statement)" --> PG
    DEC -- "429/5xx/timeout: pending,<br/>run_at = now() + jittered backoff" --> PG
    DEC -- "400 or 6 attempts: dead + DLQ row<br/>(one statement)" --> PG
    W -. "/metrics" .-> PR[Prometheus] --> GF[Grafana]
    API -. "/metrics (queue depth)" .-> PR
```

**Who owns what:** the API only inserts. Workers own the job lifecycle: claiming (lease), retries (backoff + jitter),
the DLQ, and writing results. Every worker transition is guarded by `worker_id = me`, so a worker that lost its lease
can't touch the job. Crash safety comes from leases + the reaper; consistency comes from single-statement transitions.

## v0.1 results

`python demo.py`: 10,000 jobs, 4 workers x 64 coroutines, mock provider with 10% 429, 5% 503, 1% hangs, ~200 ms median.

| Throughput | e2e p50 | e2e p99 | Retries | DLQ | Lost |
|---|---|---|---|---|---|
| 426 jobs/s | 7.7 s | 14.5 s | 1,899 | 0 | **0** |

- e2e latency (submitted → done) is mostly **queueing**: 10K jobs arrive at once and drain in 23.5 s.
- **Current bottleneck: the mock provider** (one Python process at ~96% of a core); the workers sit at ~50% CPU and
  Postgres at ~130%. Day 10 measures the real ceiling.

## Day 1–2 results

**Hardware/config:** Windows 10 laptop, Docker Desktop (WSL2), Postgres 16 default config, Python 3.12, asyncpg.

### Insert 100K jobs (`loadgen/bench_insert.py`)

| Method | rows/s | 100K in |
|---|---|---|
| naive INSERT, autocommit | 396 | ~252 s |
| naive INSERT, one transaction | 1,616 | ~62 s |
| `executemany` | 51,360 | 1.9 s |
| `INSERT ... SELECT FROM unnest(...)` | 62,200 | 1.6 s |
| `COPY` | 285,793 | 0.35 s |

### Drain 100K jobs, 1 worker (`worker/worker.py`)

| Variant | Result |
|---|---|
| Claim via primary key only | degrades over time (93, then 62 jobs/s): O(N²), each claim skips all done rows |
| **+ partial index `WHERE status='pending'`** | **100K jobs in 494.5 s (202 jobs/s), steady** |
| + `synchronous_commit = off` (experiment, not durable) | 326 jobs/s (1.75x): commit flush ≈ 40% of per-job time |

### Throughput vs concurrency, 200 ms simulated LLM latency (`loadgen/bench_concurrency.py`)

1 process, asyncpg pool of 10, two short transactions per job (claim → `running`, LLM call outside any transaction, → `done`).

![throughput vs concurrency](docs/results/concurrency.png)

| Coroutines | jobs/s | Ideal (c ÷ 0.2 s) |
|---|---|---|
| 1 | 4.6 | 5 |
| 4 | 18.5 | 20 |
| 16 | 71.2 | 80 |
| 64 | 280.8 | 320 |
| 256 | 748 (first run) / ~1,030 (re-runs) | 1,280 |

**Hypothesis "pool of 10 is the bottleneck at 256": rejected.** Pools of 10/20/40 all gave ~1,030 jobs/s. Remaining gap: per-job DB round trips, Windows timer granularity, Python at ~60% of one core. Next: more processes.

### Backpressure: claimer → bounded queue → 64 executors (`worker/queued_worker.py`)

| maxsize | jobs/s | Queue wait p50 | Queue wait p99 | Claimed but unstarted at stop |
|---|---|---|---|---|
| **8** | 308 | **0.1 ms** | 54 ms | **1** |
| 600 | 336 | 102 ms | 233 ms | 73 |

A big buffer adds latency and crash orphans without adding throughput.

## Layout

```
app/       API: POST /jobs (batch insert via unnest), GET /jobs/{id}, /metrics
worker/    relay_worker.py (current), retry.py (policy); earlier days: worker.py, async_worker.py, queued_worker.py, lease_worker.py
mockllm/   fake provider with configurable latency, 429/503/hangs, rate limit
db/        001_schema.sql ... 006_ledger.sql (run in order by Postgres on first start)
deploy/    Prometheus config, Grafana datasource + dashboard
loadgen/   benchmarks        faults/  crash tests + consistency checker        tests/  unit tests
journal/   daily notes       recall/  Anki cards        demo.py  one-command demo
```

## Day 3: crash-proof leases

Claim = timed reservation (`worker_id`, `leased_until`). Heartbeat renews it every lease/3; a reaper
returns expired leases to `pending`. Heartbeat and complete are guarded by `worker_id = me`, so a
worker that lost its lease can't extend or finish it.

Crash test (`faults/crash_test.py`): 100K jobs, 4 procs x 64 coroutines, 200 ms jobs, lease 10 s, reaper 1 s,
hard-kill a random worker every 5 s.

| Kills | Lost jobs | Orphaned jobs | Orphan recovery p50 / max | Bound (lease + reap) | Throughput |
|---|---|---|---|---|---|
| 20 | **0** | 934 | 10.5 s / **11.0 s** | 11.0 s | 966 jobs/s |

Claim query at 1M rows (900K done): partial index **0.067 ms / 5 buffers** vs primary-key scan **103 ms / 12,708 buffers**
(~1,500x). Putting the expired-lease check inside the claim (`pending OR expired`) loses the partial index (134 ms),
so a reaper does it instead. Plans: [docs/explain-day03.md](docs/explain-day03.md).

## Day 4: retries without storms

Mock LLM provider (`mockllm/server.py`): configurable latency, 429/503/hang rates, rate limit, live `/admin/config`.
Retry policy (`worker/retry.py`, unit-tested): retry 429/5xx/timeouts, never other 4xx; exponential backoff
(base 0.5 s, cap 20 s) with optional full jitter; 6 attempts, then the DLQ. Retries are durable: the job goes back to
`pending` with `run_at = now() + backoff`, so the worker is free meanwhile. Job → `dead` + DLQ row is one statement.

Random failures (43% of calls fail, 3,000 jobs): 2,986 done, **14 in the DLQ** (expected 3000 × 0.43⁶ ≈ 19), all with
6 attempts; a 400 goes to the DLQ on attempt 1.

**Retry storm** (`loadgen/bench_storm.py`): provider limit 200 req/s, 3,000 jobs at once, 500 workers.

![retry storm](docs/results/storm.png)

| Jitter | Provider calls | Wasted (429) | Peak | DLQ |
|---|---|---|---|---|
| none | 8,276 | 64% | 929/s | 0 |
| full | 9,906 | 70% | 968/s | 50 |

Finding: jitter removed the synchronised waves and idle gaps (served traffic sits flat on the limit), but **neither run
reduced the overload** (~900 req/s, 4.5x the limit, for 10 s). Backoff delays a *job*, not a *worker*: after a 429 the
worker immediately claims another job. A queue needs a global rate limit (Day 8 token bucket) or adaptive concurrency
(AIMD). Full jitter also put 50 jobs in the DLQ: shorter average waits brought retries back during the overload.

Side finding: httpx managed ~110 req/s at 64 concurrent requests in one process; aiohttp ~2,500 req/s, so the worker uses aiohttp.

## Day 6: never charge twice (exactly-once effects)

**100 crash runs (hard kills), 0 duplicate charges, 0 lost jobs**, proven by `faults/check_consistency.py`
(12 invariants) after `faults/exactly_once_test.py` (20K jobs, flaky provider, a random worker killed ~every 0.4 s).

- **Submit:** optional `Idempotency-Key` header. `idempotency_keys.key` is a PRIMARY KEY (atomic check-and-insert)
  and the key + jobs commit in one transaction. A retry replays the first answer; same key + different body = 422.
  10 concurrent same-key requests: 1 insert, 9 replays, 3 jobs (not 30).
- **Worker:** status `done` + result + `usage_ledger` row + attempt closed = **one statement**. The claim opens an
  `attempts` row in the same statement. Ledger `PRIMARY KEY (job_id)` is the safety net.
- **Provider:** calls carry `Idempotency-Key: job-<id>`; the mock replays finished answers without billing.
- **Reconciliation:** the reaper marks a dead worker's open attempt `orphaned` = "we may have paid the provider for this".

| 20K jobs, 100 kills | Provider honours keys | Provider ignores keys |
|---|---|---|
| Tenants billed (ledger rows) | 19,999 (+1 DLQ) | 19,999 (+1 DLQ) |
| **Duplicate tenant charges** | **0** | **0** |
| Lost jobs | 0 | 0 |
| Orphaned attempts | 1,253 | 889 |
| Provider calls billed to us | 20,008 | 20,992 |
| Provider work billed twice | 9 | 993 |

Exactly-once *delivery* to the provider is impossible (a crash or timeout leaves us unsure the call happened), so
duplicate *cost* lands on us; the residual 9 are retries that arrived while the first call was still running (timeout
1 s < 3 s hang). Exactly-once *effects* (one result, one charge) hold either way.

**Does the checker catch bugs?** Mutation test: `worker/_mutant_split_ledger.py` writes the ledger in a separate
transaction after `done`. Same 100-kill run: **`done_without_charge` = 85** (work done, never billed), all else 0.
