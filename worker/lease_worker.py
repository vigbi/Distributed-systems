"""Lease worker (Day 3): a claim is a timed reservation, kept alive by heartbeats.

  TX1 claim     pending -> running, worker_id = me, leased_until = now() + LEASE
  heartbeat     every LEASE/3: extend leased_until  (only if worker_id is still me)
  TX2 complete  running -> done                      (only if worker_id is still me)
  reaper        every REAP s: expired running -> pending  (the holder is presumed dead)

A crashed worker stops heartbeating, its lease runs out, the reaper frees the job,
and another worker claims it. Recovery time <= LEASE + REAP.

Usage: python worker/lease_worker.py --concurrency 64 --latency 0.2 --lease 10
       (runs until killed, or for --duration seconds)
"""
import argparse
import asyncio
import os
import time

import asyncpg

DSN = "postgresql://relay:relay@localhost:5432/relay"

CLAIM = """
UPDATE jobs SET status = 'running', worker_id = $1,
                leased_until = now() + make_interval(secs => $2),
                attempts = attempts + 1
WHERE id = (
    SELECT id FROM jobs WHERE status = 'pending'
    ORDER BY id LIMIT 1
    FOR UPDATE SKIP LOCKED
)
RETURNING id, payload
"""

HEARTBEAT = """
UPDATE jobs SET leased_until = now() + make_interval(secs => $3)
WHERE id = $1 AND worker_id = $2 AND status = 'running'
"""

COMPLETE = """
UPDATE jobs SET status = 'done', leased_until = NULL
WHERE id = $1 AND worker_id = $2 AND status = 'running'
"""

REAP = """
UPDATE jobs SET status = 'pending', worker_id = NULL, leased_until = NULL
WHERE status = 'running' AND leased_until < now()
"""


async def fake_llm(payload, latency):
    await asyncio.sleep(latency)


async def heartbeat(pool, job_id, me, lease, lost: asyncio.Event):
    """Renew the lease every lease/3 s. If the row is no longer ours, signal 'lost'."""
    while True:
        await asyncio.sleep(lease / 3)
        async with pool.acquire() as conn:
            res = await conn.execute(HEARTBEAT, job_id, me, lease)
        if res == "UPDATE 0":
            lost.set()
            return


async def run_job(pool, job, me, latency, lease, stats):
    lost = asyncio.Event()
    hb = asyncio.create_task(heartbeat(pool, job["id"], me, lease, lost))
    work = asyncio.create_task(fake_llm(job["payload"], latency))
    lost_wait = asyncio.create_task(lost.wait())
    await asyncio.wait({work, lost_wait}, return_when=asyncio.FIRST_COMPLETED)
    hb.cancel()
    lost_wait.cancel()
    if lost.is_set():            # someone else owns it now: abandon, don't complete
        work.cancel()
        stats["lost"] += 1
        return
    async with pool.acquire() as conn:
        res = await conn.execute(COMPLETE, job["id"], me)
    if res == "UPDATE 1":
        stats["done"] += 1
    else:
        stats["lost"] += 1       # lease expired between last heartbeat and completion


async def worker_loop(pool, me, latency, lease, stop_at, stats):
    while time.perf_counter() < stop_at:
        async with pool.acquire() as conn:
            job = await conn.fetchrow(CLAIM, me, lease)
        if job is None:
            await asyncio.sleep(0.05)
            continue
        await run_job(pool, job, me, latency, lease, stats)


async def reaper(pool, interval, stop_at, stats):
    while time.perf_counter() < stop_at:
        async with pool.acquire() as conn:
            res = await conn.execute(REAP)
        stats["reaped"] += int(res.split()[-1])
        await asyncio.sleep(interval)


async def run(concurrency, latency, lease, reap, duration, pool_size, worker_id=None):
    pool = await asyncpg.create_pool(DSN, min_size=2, max_size=pool_size)
    stats = {"done": 0, "lost": 0, "reaped": 0}
    wid = worker_id or f"p{os.getpid()}"
    t0 = time.perf_counter()
    stop_at = t0 + duration
    tasks = [worker_loop(pool, f"{wid}-c{i}", latency, lease, stop_at, stats) for i in range(concurrency)]
    tasks.append(reaper(pool, reap, stop_at, stats))
    await asyncio.gather(*tasks)
    dt = time.perf_counter() - t0
    await pool.close()
    return stats, dt


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--concurrency", type=int, default=64)
    ap.add_argument("--latency", type=float, default=0.2)
    ap.add_argument("--lease", type=float, default=10.0, help="lease length, s")
    ap.add_argument("--reap", type=float, default=1.0, help="reaper interval, s")
    ap.add_argument("--duration", type=float, default=float("inf"))
    ap.add_argument("--pool-size", type=int, default=10)
    ap.add_argument("--worker-id", help="process name (like a pod name); default p<pid>")
    a = ap.parse_args()
    stats, dt = asyncio.run(run(a.concurrency, a.latency, a.lease, a.reap, a.duration, a.pool_size, a.worker_id))
    print(f"{stats} in {dt:.1f}s = {stats['done'] / dt:.1f} jobs/s")


if __name__ == "__main__":
    main()
