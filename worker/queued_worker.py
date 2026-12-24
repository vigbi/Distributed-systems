"""Claimer -> bounded asyncio.Queue -> executors (backpressure demo).

One claimer pulls jobs from Postgres as fast as the queue allows.
N executors take jobs from the queue, call the (fake) LLM, and complete them.
When the queue is full, `await queue.put()` blocks: the claimer slows to executor speed.

Usage: python worker/queued_worker.py --executors 64 --maxsize 8 --duration 15
"""
import argparse
import asyncio
import statistics
import time

import asyncpg

from worker.async_worker import CLAIM, COMPLETE, DSN


async def claimer(pool, queue, stop_at, stats):
    while time.perf_counter() < stop_at:
        async with pool.acquire() as conn:
            job = await conn.fetchrow(CLAIM)
        if job is None:
            await asyncio.sleep(0.05)
            continue
        await queue.put((job["id"], time.perf_counter()))  # blocks when full = backpressure
        stats["max_depth"] = max(stats["max_depth"], queue.qsize())


async def executor(pool, queue, latency, stats):
    while True:
        job_id, enqueued_at = await queue.get()
        stats["queue_wait"].append(time.perf_counter() - enqueued_at)
        await asyncio.sleep(latency)  # fake LLM call
        async with pool.acquire() as conn:
            await conn.execute(COMPLETE, job_id)
        stats["done"] += 1
        queue.task_done()


async def run(executors, maxsize, latency, duration, pool_size=10):
    pool = await asyncpg.create_pool(DSN, min_size=pool_size, max_size=pool_size)
    queue = asyncio.Queue(maxsize=maxsize)
    stats = {"done": 0, "queue_wait": [], "max_depth": 0}
    t0 = time.perf_counter()
    workers = [asyncio.create_task(executor(pool, queue, latency, stats)) for _ in range(executors)]
    await claimer(pool, queue, t0 + duration, stats)
    dt = time.perf_counter() - t0
    held = queue.qsize()  # claimed ('running' in DB) but not started: orphans if we crashed now
    for w in workers:
        w.cancel()
    await pool.close()
    waits = sorted(stats["queue_wait"]) or [0]
    return {
        "jobs_per_s": stats["done"] / dt,
        "queue_wait_p50_ms": statistics.median(waits) * 1000,
        "queue_wait_p99_ms": waits[int(len(waits) * 0.99) - 1] * 1000,
        "max_depth": stats["max_depth"],
        "held_at_stop": held,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--executors", type=int, default=64)
    ap.add_argument("--maxsize", type=int, default=8)
    ap.add_argument("--latency", type=float, default=0.2)
    ap.add_argument("--duration", type=float, default=15)
    a = ap.parse_args()
    r = asyncio.run(run(a.executors, a.maxsize, a.latency, a.duration))
    print(r)


if __name__ == "__main__":
    main()
