"""Exactly-once crash test (Day 6): hard-kill workers N times mid-run, then prove 0 duplicates and 0 lost jobs.

- Stops the compose workers (so only our killable local workers touch the queue); restarts them at the end.
- Loads JOBS jobs; sets the mock provider flaky (429 / 503 / hangs) so retries, timeouts and DLQ all happen.
- Runs PROCS relay_worker processes; every KILL_EVERY s hard-kills (TerminateProcess / SIGKILL) a random one
  at whatever point it happens to be (claim, mid-call, after the call but before commit...) and starts a new one.
- Waits for the queue to drain, then runs every invariant in check_consistency.py, plus the provider's bill.

Usage: python faults/exactly_once_test.py --jobs 20000 --kills 100          (add --no-idem: provider ignores keys)
"""
import argparse
import asyncio
import random
import subprocess
import sys
import time
from pathlib import Path

import aiohttp
import asyncpg

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from faults.check_consistency import DSN, check, info  # noqa: E402
from loadgen.bench_concurrency import reset_jobs  # noqa: E402

MOCK = "http://127.0.0.1:8001"


def start_worker(a, name):
    return subprocess.Popen(
        [sys.executable, str(ROOT / "worker" / a.worker_script),
         "--concurrency", str(a.concurrency), "--lease", str(a.lease), "--reap", str(a.reap),
         "--timeout", str(a.timeout), "--pool-size", "8", "--worker-id", name],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


async def main(a):
    subprocess.run(["docker", "compose", "stop", "worker"], cwd=ROOT, capture_output=True)
    procs = []
    try:
        await reset_jobs(a.jobs)
        async with aiohttp.ClientSession() as http:
            await http.post(f"{MOCK}/admin/config", json={
                "p429": 0.10, "p5xx": 0.05, "p_hang": 0.01, "hang_s": 3.0, "rps_limit": 0,
                "latency_median_ms": 200, "idempotency": not a.no_idem})
            await http.get(f"{MOCK}/admin/billing", params={"reset": 1})
        conn = await asyncpg.connect(DSN)
        procs = [start_worker(a, f"w{i}") for i in range(a.procs)]
        spawned, kills, t0 = a.procs, 0, time.perf_counter()
        while kills < a.kills:
            await asyncio.sleep(a.kill_every * random.uniform(0.5, 1.5))   # random point in the job lifecycle
            i = random.randrange(len(procs))
            procs[i].kill()
            procs[i].wait()
            procs[i] = start_worker(a, f"w{spawned}")
            spawned += 1
            kills += 1
            if kills % 20 == 0:
                done = await conn.fetchval("SELECT count(*) FROM jobs WHERE status IN ('done', 'dead')")
                print(f"[{time.perf_counter() - t0:5.1f}s] kills={kills} finished={done}/{a.jobs}")
        while await conn.fetchval("SELECT count(*) FROM jobs WHERE status IN ('pending', 'running')"):
            await asyncio.sleep(0.5)
        elapsed = time.perf_counter() - t0
        for p in procs:
            p.kill()
        await asyncio.sleep(0.5)
        res, inf = await check(conn, drained=True), await info(conn)
        await conn.close()
        async with aiohttp.ClientSession() as http:
            bill = await (await http.get(f"{MOCK}/admin/billing")).json()
    finally:
        for p in procs:
            p.kill()
        subprocess.run(["docker", "compose", "start", "worker"], cwd=ROOT, capture_output=True)

    print(f"\n{a.jobs} jobs, {a.procs} procs x {a.concurrency}, lease {a.lease}s, kills {kills}, "
          f"{elapsed:.1f}s, provider idempotency {'OFF' if a.no_idem else 'on'}")
    print(f"done={inf['done']} dead={inf['dead']} ledger_rows={inf['ledger_rows']} "
          f"attempts={inf['attempts']} orphaned_attempts={inf['orphaned_attempts']}")
    print(f"provider: billed_calls={bill['billed_calls']} replays={bill['replays']} "
          f"double_billed={bill['double_billed']}  (we billed tenants for {inf['ledger_rows']} jobs)")
    for k, v in res.items():
        print(f"  {'OK  ' if v == 0 else 'FAIL'} {k:24} {v}")
    assert not any(res.values()), "INVARIANT VIOLATED"
    print(f"PASS: {kills} crashes, 0 duplicate charges, 0 lost jobs")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=20_000)
    ap.add_argument("--procs", type=int, default=4)
    ap.add_argument("--concurrency", type=int, default=32)
    ap.add_argument("--lease", type=float, default=2.0)
    ap.add_argument("--reap", type=float, default=0.5)
    ap.add_argument("--timeout", type=float, default=1.0)
    ap.add_argument("--kills", type=int, default=100)
    ap.add_argument("--kill-every", type=float, default=0.4)
    ap.add_argument("--no-idem", action="store_true")
    ap.add_argument("--worker-script", default="relay_worker.py", help="e.g. a deliberately broken mutant")
    asyncio.run(main(ap.parse_args()))
