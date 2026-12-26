"""Relay worker (Day 4): leases + heartbeat (Day 3) + real HTTP calls + durable retries + DLQ.

  claim     pending & run_at <= now()  ->  running (lease)
  call      POST mock LLM with a timeout
  ok        -> done
  retryable -> pending, run_at = now() + backoff   (coroutine is free meanwhile)
  fatal / attempts used up -> dead + DLQ row        (one atomic statement)
Every transition is guarded by worker_id = me.

Usage: python worker/relay_worker.py --concurrency 64 --jitter full
"""
import argparse
import asyncio
import json
import os
import sys
import time
from pathlib import Path

import aiohttp
import asyncpg

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from worker.retry import FATAL, OK, Policy  # noqa: E402

DSN = "postgresql://relay:relay@localhost:5432/relay"
# 127.0.0.1, not localhost: on Windows localhost tries IPv6 first.
# aiohttp, not httpx: httpx collapsed to ~110 req/s at 64 concurrent requests in one process (aiohttp: ~2,500).
LLM_URL = "http://127.0.0.1:8001/v1/complete"

CLAIM = """
UPDATE jobs SET status = 'running', worker_id = $1,
                leased_until = now() + make_interval(secs => $2), attempts = attempts + 1
WHERE id = (
    SELECT id FROM jobs WHERE status = 'pending' AND run_at <= now()
    ORDER BY run_at, id LIMIT 1
    FOR UPDATE SKIP LOCKED
)
RETURNING id, payload, attempts
"""
HEARTBEAT = """
UPDATE jobs SET leased_until = now() + make_interval(secs => $3)
WHERE id = $1 AND worker_id = $2 AND status = 'running'
"""
COMPLETE = """
UPDATE jobs SET status = 'done', leased_until = NULL, last_error = NULL
WHERE id = $1 AND worker_id = $2 AND status = 'running'
"""
RETRY_LATER = """
UPDATE jobs SET status = 'pending', worker_id = NULL, leased_until = NULL,
                run_at = now() + make_interval(secs => $3), last_error = $4
WHERE id = $1 AND worker_id = $2 AND status = 'running'
"""
# One statement = one transaction: the job can't be 'dead' without a DLQ row, or vice versa.
TO_DLQ = """
WITH d AS (
    UPDATE jobs SET status = 'dead', leased_until = NULL, last_error = $3
    WHERE id = $1 AND worker_id = $2 AND status = 'running'
    RETURNING id, tenant, payload, attempts, last_error
)
INSERT INTO dlq (job_id, tenant, payload, attempts, last_error)
SELECT id, tenant, payload, attempts, last_error FROM d
"""
REAP = """
UPDATE jobs SET status = 'pending', worker_id = NULL, leased_until = NULL, run_at = now()
WHERE status = 'running' AND leased_until < now()
"""


async def call_llm(http: aiohttp.ClientSession, payload) -> tuple[int | None, str]:
    """-> (HTTP status or None for timeout/connection error, short error text)."""
    try:
        async with http.post(LLM_URL, json={"prompt": payload.get("prompt", "")}) as r:
            await r.read()
            return r.status, "" if r.status < 300 else f"http {r.status}"
    except asyncio.TimeoutError:
        return None, "timeout"
    except aiohttp.ClientError as e:
        return None, f"transport: {type(e).__name__}"


async def heartbeat(pool, job_id, me, lease):
    while True:
        await asyncio.sleep(lease / 3)
        async with pool.acquire() as conn:
            if await conn.execute(HEARTBEAT, job_id, me, lease) == "UPDATE 0":
                return  # lease lost; the guarded transitions below will no-op


async def worker_loop(pool, http, me, policy, lease, stop_at, stats):
    while time.perf_counter() < stop_at:
        async with pool.acquire() as conn:
            job = await conn.fetchrow(CLAIM, me, lease)
        if job is None:
            await asyncio.sleep(0.05)
            continue
        hb = asyncio.create_task(heartbeat(pool, job["id"], me, lease))
        try:
            payload = json.loads(job["payload"]) if isinstance(job["payload"], str) else job["payload"]
            status, err = await call_llm(http, payload)
        finally:
            hb.cancel()
        kind, delay = policy.next_step(status, job["attempts"])
        async with pool.acquire() as conn:
            if kind == OK:
                res = await conn.execute(COMPLETE, job["id"], me)
                stats["done"] += res == "UPDATE 1"
            elif kind == FATAL:
                await conn.execute(TO_DLQ, job["id"], me, err)
                stats["dead"] += 1
            else:
                await conn.execute(RETRY_LATER, job["id"], me, delay, err)
                stats["retried"] += 1


async def reaper(pool, interval, stop_at):
    while time.perf_counter() < stop_at:
        async with pool.acquire() as conn:
            await conn.execute(REAP)
        await asyncio.sleep(interval)


async def run(concurrency, policy, lease=10.0, timeout=2.0, duration=float("inf"),
              pool_size=20, worker_id=None, reap=1.0):
    pool = await asyncpg.create_pool(DSN, min_size=2, max_size=pool_size)
    stats = {"done": 0, "retried": 0, "dead": 0}
    wid = worker_id or f"p{os.getpid()}"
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
    ap.add_argument("--worker-id")
    a = ap.parse_args()
    policy = Policy(a.base, a.cap, a.max_attempts, a.jitter)
    stats, dt = asyncio.run(run(a.concurrency, policy, a.lease, a.timeout, a.duration, worker_id=a.worker_id))
    print(f"{stats} in {dt:.1f}s")


if __name__ == "__main__":
    main()
