"""Crash test (Day 3): hard-kill random workers mid-run; prove no job is lost.

- Loads N jobs, starts P lease_worker processes.
- Every KILL_EVERY s: hard-kill (SIGKILL / TerminateProcess) a random worker, start a replacement.
- For each job the victim held, measure orphan time = kill -> another worker owns it (or done).
- Ends when every job is done. Asserts: done == N, nothing pending/running.

Usage: python faults/crash_test.py --jobs 100000 --procs 4 --kill-every 5 --lease 10
"""
import argparse
import asyncio
import random
import statistics
import subprocess
import sys
import time
from pathlib import Path

import asyncpg

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from loadgen.bench_concurrency import reset_jobs  # noqa: E402
from worker.lease_worker import DSN  # noqa: E402


def start_worker(a, name):
    p = subprocess.Popen(
        [sys.executable, str(ROOT / "worker" / "lease_worker.py"),
         "--concurrency", str(a.concurrency), "--latency", str(a.latency),
         "--lease", str(a.lease), "--reap", str(a.reap), "--worker-id", name],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    p.name = name
    return p


async def main(a):
    await reset_jobs(a.jobs)
    conn = await asyncpg.connect(DSN)
    procs = [start_worker(a, f"w{i}") for i in range(a.procs)]
    spawned = a.procs
    orphans = {}          # job id -> (victim worker prefix, kill time)
    orphan_times = []
    kills = 0
    t0 = time.perf_counter()
    next_kill = t0 + a.kill_every

    while True:
        await asyncio.sleep(0.2)
        now = time.perf_counter()

        # Resolve orphans: recovered once someone else owns the job, or it is done.
        if orphans:
            rows = await conn.fetch(
                "SELECT id, status, worker_id FROM jobs WHERE id = ANY($1::bigint[])", list(orphans))
            for r in rows:
                prefix, killed_at = orphans[r["id"]]
                if r["status"] == "done" or (r["worker_id"] and not r["worker_id"].startswith(prefix)):
                    orphan_times.append(now - killed_at)
                    del orphans[r["id"]]

        # Kill phase.
        if now >= next_kill and kills < a.max_kills:
            victim = random.choice(procs)
            prefix = victim.name + "-"
            victim.kill()                     # hard kill: no cleanup, no goodbye
            victim.wait()
            killed_at = time.perf_counter()
            held = await conn.fetch(
                "SELECT id FROM jobs WHERE status = 'running' AND worker_id LIKE $1", prefix + "%")
            for r in held:
                orphans[r["id"]] = (prefix, killed_at)
            procs[procs.index(victim)] = start_worker(a, f"w{spawned}")
            spawned += 1
            kills += 1
            next_kill = killed_at + a.kill_every
            print(f"[{killed_at - t0:6.1f}s] killed {prefix[:-1]} holding {len(held)} jobs")

        counts = dict(await conn.fetch("SELECT status, count(*) FROM jobs GROUP BY status"))
        if counts.get("done", 0) == a.jobs and not orphans:
            break

    elapsed = time.perf_counter() - t0
    for p in procs:
        p.kill()
    stats = await conn.fetchrow(
        "SELECT count(*) FILTER (WHERE status='done') AS done,"
        "       count(*) FILTER (WHERE status<>'done') AS not_done,"
        "       count(*) FILTER (WHERE attempts > 1) AS retried,"
        "       max(attempts) AS max_attempts FROM jobs")
    await conn.close()

    print(f"\n{a.jobs} jobs, {a.procs} procs x {a.concurrency} coroutines, lease {a.lease}s, reap {a.reap}s")
    print(f"kills: {kills}, finished in {elapsed:.1f}s ({a.jobs / elapsed:.0f} jobs/s)")
    print(f"done={stats['done']} not_done={stats['not_done']} retried={stats['retried']} "
          f"max_attempts={stats['max_attempts']}")
    if orphan_times:
        print(f"orphaned jobs: {len(orphan_times)}; recovery s: "
              f"p50={statistics.median(orphan_times):.1f} max={max(orphan_times):.1f} "
              f"(bound: lease + reap = {a.lease + a.reap:.1f})")
    assert stats["done"] == a.jobs and stats["not_done"] == 0, "LOST JOBS"
    print("PASS: every job finished")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=100_000)
    ap.add_argument("--procs", type=int, default=4)
    ap.add_argument("--concurrency", type=int, default=64)
    ap.add_argument("--latency", type=float, default=0.2)
    ap.add_argument("--lease", type=float, default=10.0)
    ap.add_argument("--reap", type=float, default=1.0)
    ap.add_argument("--kill-every", type=float, default=5.0)
    ap.add_argument("--max-kills", type=int, default=10**9)
    asyncio.run(main(ap.parse_args()))
