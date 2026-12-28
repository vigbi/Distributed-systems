"""Relay worker: leases + heartbeat (Day 3), durable retries + DLQ (Day 4), results + metrics (Day 5),
exactly-once effects (Day 6).

  claim     pending & run_at <= now()  ->  running (lease)  + attempts row opened   (one statement)
  call      POST provider with Idempotency-Key: job-<id>  and a timeout
  ok        -> done + results row + usage_ledger row + attempt closed            (one statement)
  retryable -> pending, run_at = now() + backoff + attempt closed  (coroutine is free meanwhile)
  fatal / attempts used up -> dead + DLQ row + attempt closed                    (one statement)
  reaper    expired lease -> pending + attempt marked 'orphaned' (reconciliation: maybe paid, no effect)
Every transition is guarded by worker_id = me, so a worker that lost its lease changes nothing.

Usage: python worker/relay_worker.py --concurrency 64 --jitter full --metrics-port 9101
Env: RELAY_DSN, RELAY_LLM_URL (defaults: local Docker Postgres, local mock LLM)
"""
import argparse
import asyncio
import json
import os
import socket
import sys
import time
from pathlib import Path

import aiohttp
import asyncpg
from prometheus_client import Counter, Histogram, start_http_server

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from worker.retry import FATAL, OK, Policy  # noqa: E402

DSN = os.environ.get("RELAY_DSN", "postgresql://relay:relay@localhost:5432/relay")
# 127.0.0.1, not localhost: on Windows localhost tries IPv6 first.
# aiohttp, not httpx: httpx collapsed to ~110 req/s at 64 concurrent requests in one process (aiohttp: ~2,500).
LLM_URL = os.environ.get("RELAY_LLM_URL", "http://127.0.0.1:8001/v1/complete")

# --- metrics (scraped by Prometheus from :<metrics-port>/metrics) ---
JOBS = Counter("relay_jobs_total", "Job attempts by outcome", ["outcome"])          # done | retry | dead
LLM_CALLS = Counter("relay_llm_calls_total", "Provider calls by result", ["code"])  # 200 | 429 | 503 | timeout ...
CLAIM_S = Histogram("relay_claim_seconds", "Claim query latency",
                    buckets=(.0005, .001, .002, .005, .01, .02, .05, .1, .25, .5, 1))
LLM_S = Histogram("relay_llm_seconds", "Provider call latency",
                  buckets=(.05, .1, .2, .3, .5, .75, 1, 1.5, 2, 3, 5))
E2E_S = Histogram("relay_job_e2e_seconds", "Job submitted -> done",
                  buckets=(.25, .5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600))

# Claim + open the attempt in one statement: jobs.attempts and the attempts log can never disagree.
CLAIM = """
WITH c AS (
    UPDATE jobs SET status = 'running', worker_id = $1,
                    leased_until = now() + make_interval(secs => $2), attempts = attempts + 1
    WHERE id = (
        SELECT id FROM jobs WHERE status = 'pending' AND run_at <= now()
        ORDER BY run_at, id LIMIT 1
        FOR UPDATE SKIP LOCKED
    )
    RETURNING id, payload, attempts
), a AS (
    INSERT INTO attempts (job_id, attempt, worker_id) SELECT id, attempts, $1 FROM c
)
SELECT id, payload, attempts FROM c
"""
HEARTBEAT = """
UPDATE jobs SET leased_until = now() + make_interval(secs => $3)
WHERE id = $1 AND worker_id = $2 AND status = 'running'
"""
# Status + result + bill + attempt log in ONE statement (= one transaction): all four commit or none do.
# A crash before commit leaves no result and no charge; the job is simply retried.
COMPLETE = """
WITH j AS (
    UPDATE jobs SET status = 'done', leased_until = NULL, last_error = NULL
    WHERE id = $1 AND worker_id = $2 AND status = 'running'
    RETURNING id, tenant, attempts, extract(epoch FROM now() - created_at)::float8 AS latency_s
), r AS (
    INSERT INTO results (job_id, output, input_tokens, output_tokens, latency_s)
    SELECT id, $3, $4, $5, latency_s FROM j
), a AS (
    UPDATE attempts SET finished_at = now(), outcome = 'done'
    FROM j WHERE attempts.job_id = j.id AND attempts.attempt = j.attempts
)
SELECT latency_s FROM j
"""
RETRY_LATER = """
WITH j AS (
    UPDATE jobs SET status = 'pending', worker_id = NULL, leased_until = NULL,
                    run_at = now() + make_interval(secs => $3), last_error = $4
    WHERE id = $1 AND worker_id = $2 AND status = 'running'
    RETURNING id, attempts
)
UPDATE attempts SET finished_at = now(), outcome = 'retry', error = $4
FROM j WHERE attempts.job_id = j.id AND attempts.attempt = j.attempts
"""
# One statement = one transaction: the job can't be 'dead' without a DLQ row, or vice versa.
TO_DLQ = """
WITH d AS (
    UPDATE jobs SET status = 'dead', leased_until = NULL, last_error = $3
    WHERE id = $1 AND worker_id = $2 AND status = 'running'
    RETURNING id, tenant, payload, attempts, last_error
), q AS (
    INSERT INTO dlq (job_id, tenant, payload, attempts, last_error)
    SELECT id, tenant, payload, attempts, last_error FROM d
)
UPDATE attempts SET finished_at = now(), outcome = 'dead', error = $3
FROM d WHERE attempts.job_id = d.id AND attempts.attempt = d.attempts
"""
# Reaper + reconciliation: free the job AND record that its open attempt was orphaned
# (the provider may have done, and billed, that work; we stored no effect from it).
# MUTANT: ledger written in its own transaction AFTER T2a commits (the bug we want the checker to catch)
LEDGER = """
INSERT INTO usage_ledger (job_id, tenant, input_tokens, output_tokens, cost_micros)
SELECT id, tenant, $2, $3, $2 * 1 + $3 * 3 FROM jobs WHERE id = $1
"""
REAP = """
WITH r AS (
    UPDATE jobs SET status = 'pending', worker_id = NULL, leased_until = NULL, run_at = now()
    WHERE status = 'running' AND leased_until < now()
    RETURNING id, attempts
)
UPDATE attempts SET finished_at = now(), outcome = 'orphaned'
FROM r WHERE attempts.job_id = r.id AND attempts.attempt = r.attempts
"""


async def call_llm(http: aiohttp.ClientSession, job_id, payload) -> tuple[int | None, str, dict | None]:
    """-> (HTTP status or None for timeout/connection error, short error text, response body if 2xx).
    Idempotency-Key = job id (not attempt): a retry after a crash or timeout asks for the SAME work,
    so a provider that supports keys returns the stored answer instead of billing us again."""
    t = time.perf_counter()
    try:
        async with http.post(LLM_URL, json={"prompt": payload.get("prompt", "")},
                             headers={"Idempotency-Key": f"job-{job_id}"}) as r:
            body = await r.json() if r.status < 300 else None
            await r.read()
            LLM_CALLS.labels(str(r.status)).inc()
            return r.status, "" if r.status < 300 else f"http {r.status}", body
    except asyncio.TimeoutError:
        LLM_CALLS.labels("timeout").inc()
        return None, "timeout", None
    except aiohttp.ClientError as e:
        LLM_CALLS.labels("transport").inc()
        return None, f"transport: {type(e).__name__}", None
    finally:
        LLM_S.observe(time.perf_counter() - t)


async def heartbeat(pool, job_id, me, lease):
    while True:
        await asyncio.sleep(lease / 3)
        async with pool.acquire() as conn:
            if await conn.execute(HEARTBEAT, job_id, me, lease) == "UPDATE 0":
                return  # lease lost; the guarded transitions below will no-op


async def worker_loop(pool, http, me, policy, lease, stop_at, stats):
    while time.perf_counter() < stop_at:
        t = time.perf_counter()
        async with pool.acquire() as conn:
            job = await conn.fetchrow(CLAIM, me, lease)
        CLAIM_S.observe(time.perf_counter() - t)
        if job is None:
            await asyncio.sleep(0.05)
            continue
        hb = asyncio.create_task(heartbeat(pool, job["id"], me, lease))
        try:
            payload = json.loads(job["payload"]) if isinstance(job["payload"], str) else job["payload"]
            status, err, body = await call_llm(http, job["id"], payload)
        finally:
            hb.cancel()
        kind, delay = policy.next_step(status, job["attempts"])
        async with pool.acquire() as conn:
            if kind == OK:
                latency = await conn.fetchval(COMPLETE, job["id"], me, body["text"],
                                              body["input_tokens"], body["output_tokens"])
                if latency is not None:          # None: we lost the lease, someone else owns it
                    await conn.execute(LEDGER, job["id"], body["input_tokens"], body["output_tokens"])  # T2b
                    stats["done"] += 1
                    JOBS.labels("done").inc()
                    E2E_S.observe(latency)
            elif kind == FATAL:
                await conn.execute(TO_DLQ, job["id"], me, err)
                stats["dead"] += 1
                JOBS.labels("dead").inc()
            else:
                await conn.execute(RETRY_LATER, job["id"], me, delay, err)
                stats["retried"] += 1
                JOBS.labels("retry").inc()


async def reaper(pool, interval, stop_at):
    while time.perf_counter() < stop_at:
        async with pool.acquire() as conn:
            await conn.execute(REAP)
        await asyncio.sleep(interval)


async def run(concurrency, policy, lease=10.0, timeout=2.0, duration=float("inf"),
              pool_size=20, worker_id=None, reap=1.0):
    pool = await asyncpg.create_pool(DSN, min_size=2, max_size=pool_size)
    stats = {"done": 0, "retried": 0, "dead": 0}
    # Hostname + pid: in containers every replica is often pid 1, so pid alone would collide
    # and break the worker_id = me guard.
    wid = worker_id or f"{socket.gethostname()}-{os.getpid()}"
    t0 = time.perf_counter()
    stop_at = t0 + duration
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=timeout),
                                     connector=aiohttp.TCPConnector(limit=concurrency)) as http:
        tasks = [worker_loop(pool, http, f"{wid}-c{i}", policy, lease, stop_at, stats)
                 for i in range(concurrency)]
        tasks.append(reaper(pool, reap, stop_at))
        await asyncio.gather(*tasks)
    await pool.close()
    return stats, time.perf_counter() - t0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--concurrency", type=int, default=64)
    ap.add_argument("--jitter", choices=["full", "none"], default="full")
    ap.add_argument("--base", type=float, default=0.5)
    ap.add_argument("--cap", type=float, default=20.0)
    ap.add_argument("--max-attempts", type=int, default=6)
    ap.add_argument("--timeout", type=float, default=2.0, help="HTTP timeout, s")
    ap.add_argument("--lease", type=float, default=10.0)
    ap.add_argument("--duration", type=float, default=float("inf"))
    ap.add_argument("--reap", type=float, default=1.0, help="reaper interval, s")
    ap.add_argument("--worker-id")
    ap.add_argument("--metrics-port", type=int, default=0, help="expose Prometheus /metrics (0 = off)")
    ap.add_argument("--pool-size", type=int, default=20)
    a = ap.parse_args()
    if a.metrics_port:
        start_http_server(a.metrics_port)
    policy = Policy(a.base, a.cap, a.max_attempts, a.jitter)
    stats, dt = asyncio.run(run(a.concurrency, policy, a.lease, a.timeout, a.duration,
                                 pool_size=a.pool_size, worker_id=a.worker_id, reap=a.reap))
    print(f"{stats} in {dt:.1f}s")


if __name__ == "__main__":
    main()
