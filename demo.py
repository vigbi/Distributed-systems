"""Relay v0.1 demo: one command, end to end.

  python demo.py [--jobs 10000] [--no-build]

1. docker compose up (Postgres, mock LLM, API, 4 workers x 64 coroutines, Prometheus, Grafana)
2. make the mock provider flaky: 10% 429, 5% 503, 1% hangs (client timeout 2 s)
3. submit the jobs through POST /jobs in batches
4. wait until every job is done or in the DLQ, then print the results table
Watch it live: http://localhost:3000 (Grafana, dashboard "Relay")
"""
import argparse
import asyncio
import json
import subprocess
import time
import urllib.request

import asyncpg

API = "http://127.0.0.1:8000"
MOCK = "http://127.0.0.1:8001"
DSN = "postgresql://relay:relay@localhost:5432/relay"
FLAKY = {"latency_median_ms": 200, "latency_sigma": 0.5, "p429": 0.10, "p5xx": 0.05,
         "p_hang": 0.01, "hang_s": 5, "rps_limit": 0}


def http(method, url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


def wait_for(url, what, timeout=90):
    t = time.time()
    while time.time() - t < timeout:
        try:
            return http("GET", url)
        except Exception:
            time.sleep(1)
    raise SystemExit(f"{what} did not come up at {url}")


async def report(first_id, n):
    conn = await asyncpg.connect(DSN)
    while True:
        c = dict(await conn.fetch("SELECT status, count(*) FROM jobs WHERE id >= $1 GROUP BY status", first_id))
        finished = c.get("done", 0) + c.get("dead", 0)
        print(f"\r  done {c.get('done', 0):>6}  dead {c.get('dead', 0):>4}  "
              f"waiting {c.get('pending', 0):>6}  running {c.get('running', 0):>4}", end="", flush=True)
        if finished == n:
            break
        await asyncio.sleep(1)
    print()
    r = await conn.fetchrow("""
        SELECT count(*) FILTER (WHERE j.status = 'done')                       AS done,
               count(*) FILTER (WHERE j.status = 'dead')                       AS dead,
               sum(j.attempts - 1)                                              AS retries,
               extract(epoch FROM max(r.created_at) - min(j.created_at))        AS wall_s,
               percentile_cont(0.5)  WITHIN GROUP (ORDER BY r.latency_s)        AS p50,
               percentile_cont(0.99) WITHIN GROUP (ORDER BY r.latency_s)        AS p99
        FROM jobs j LEFT JOIN results r ON r.job_id = j.id
        WHERE j.id >= $1""", first_id)
    errors = await conn.fetch("SELECT last_error, count(*) FROM dlq WHERE job_id >= $1 GROUP BY 1", first_id)
    await conn.close()
    return r, errors


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=10_000)
    ap.add_argument("--no-build", action="store_true")
    a = ap.parse_args()

    print("1. starting the stack (docker compose up)...")
    subprocess.run(["docker", "compose", "up", "-d"] + ([] if a.no_build else ["--build"]),
                   check=True, capture_output=True)
    wait_for(API + "/healthz", "API")
    wait_for(MOCK + "/admin/config", "mock LLM")

    print("2. mock provider: 10% 429, 5% 503, 1% hang, ~200 ms median latency")
    http("POST", MOCK + "/admin/config", FLAKY)

    print(f"3. submitting {a.jobs:,} jobs...   live dashboard: http://localhost:3000")
    first_id, left = None, a.jobs
    while left:
        n = min(left, 10_000)
        res = http("POST", API + "/jobs", {"jobs": [{"tenant": f"tenant-{i % 5}",
                                                    "payload": {"prompt": f"summarise doc {i}"}}
                                                   for i in range(n)]})
        first_id = first_id or res["first_id"]
        left -= n

    print("4. processing:")
    r, errors = asyncio.run(report(first_id, a.jobs))
    print(f"""
Results ({a.jobs:,} jobs, 4 workers x 64 coroutines, flaky mock provider)
  throughput     {r['done'] / r['wall_s']:,.0f} jobs/s   ({r['wall_s']:.1f} s wall clock)
  e2e latency    p50 {r['p50']:.2f} s   p99 {r['p99']:.2f} s   (submitted -> done, includes queueing)
  retries        {r['retries']:,}
  DLQ            {r['dead']}  {dict((e['last_error'], e['count']) for e in errors) or ''}
  lost           {a.jobs - r['done'] - r['dead']}
Example job: {API}/jobs/{first_id}""")


if __name__ == "__main__":
    main()
