"""Async worker: N coroutines share one asyncpg pool.

Each coroutine loops:  TX1 claim (pending -> running)  ->  fake LLM call  ->  TX2 complete (-> done)
No transaction or connection is held during the LLM call.

Usage: python worker/async_worker.py --concurrency 64 --latency 0.2 --duration 15
"""
import argparse
import asyncio
import time

import asyncpg

DSN = "postgresql://relay:relay@localhost:5432/relay"

# TX1: one statement = one round trip; lock + status change are atomic.
CLAIM = """
UPDATE jobs SET status = 'running'
WHERE id = (
    SELECT id FROM jobs
    WHERE status = 'pending'
    ORDER BY id
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
RETURNING id, payload
"""

# TX2
COMPLETE = "UPDATE jobs SET status = 'done', attempts = attempts + 1 WHERE id = $1"


async def fake_llm(payload, latency):
    await asyncio.sleep(latency)  # I/O wait: the event loop runs other coroutines meanwhile


async def worker_loop(pool, latency, stop_at, stats):
    while time.perf_counter() < stop_at:
        async with pool.acquire() as conn:          # borrow a connection for ~1 ms
            job = await conn.fetchrow(CLAIM)
        if job is None:
            await asyncio.sleep(0.05)               # queue empty: back off briefly
            continue
        await fake_llm(job["payload"], latency)     # no connection held here
        async with pool.acquire() as conn:
            await conn.execute(COMPLETE, job["id"])
        stats["done"] += 1


async def run(concurrency, latency, duration, pool_size):
    pool = await asyncpg.create_pool(DSN, min_size=pool_size, max_size=pool_size)
    stats = {"done": 0}
    t0 = time.perf_counter()
    stop_at = t0 + duration
    await asyncio.gather(*(worker_loop(pool, latency, stop_at, stats) for _ in range(concurrency)))
    dt = time.perf_counter() - t0
    await pool.close()
    return stats["done"], dt


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--concurrency", type=int, default=16)
    ap.add_argument("--latency", type=float, default=0.2)
    ap.add_argument("--duration", type=float, default=15)
    ap.add_argument("--pool-size", type=int, default=10)
    a = ap.parse_args()
    done, dt = asyncio.run(run(a.concurrency, a.latency, a.duration, a.pool_size))
    print(f"concurrency={a.concurrency} pool={a.pool_size} latency={a.latency}s: "
          f"{done} jobs in {dt:.1f}s = {done / dt:.1f} jobs/s")


if __name__ == "__main__":
    main()
