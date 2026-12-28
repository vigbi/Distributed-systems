"""Throughput vs concurrency for the async worker. Writes CSV + PNG to docs/results/.

Usage: python loadgen/bench_concurrency.py
"""
import asyncio
import csv
import json
import pathlib
import sys

import asyncpg

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from worker.async_worker import DSN, run  # noqa: E402

LEVELS = [1, 4, 16, 64, 256]
LATENCY = 0.2
DURATION = 15
POOL_SIZE = 10
OUT = pathlib.Path(__file__).resolve().parents[1] / "docs" / "results"


async def reset_jobs(n):
    conn = await asyncpg.connect(DSN)
    await conn.execute("TRUNCATE jobs, dlq, results, attempts, usage_ledger, idempotency_keys RESTART IDENTITY")
    rows = [(f"tenant-{i % 10}", json.dumps({"prompt": f"doc {i}"})) for i in range(n)]
    await conn.copy_records_to_table("jobs", records=rows, columns=["tenant", "payload"])
    await conn.execute("VACUUM ANALYZE jobs")
    await conn.close()


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    results = []
    for c in LEVELS:
        asyncio.run(reset_jobs(50_000))
        done, dt = asyncio.run(run(c, LATENCY, DURATION, POOL_SIZE))
        rate = done / dt
        ideal = c / LATENCY
        results.append((c, rate, ideal))
        print(f"concurrency {c:>4}: {rate:8.1f} jobs/s   (ideal {ideal:7.1f}, {rate / ideal:5.0%})")

    with open(OUT / "concurrency.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["concurrency", "jobs_per_s", "ideal_jobs_per_s"])
        w.writerows(results)

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    xs = [r[0] for r in results]
    fig, ax = plt.subplots(figsize=(7, 4.5))
    ax.plot(xs, [r[2] for r in results], "--", color="#999", label="ideal (Little's Law: c / latency)")
    ax.plot(xs, [r[1] for r in results], "o-", color="#2563eb", label="measured")
    ax.set_xscale("log", base=2)
    ax.set_yscale("log")
    ax.set_xticks(xs, [str(x) for x in xs])
    ax.set_xlabel("concurrent coroutines (1 process, pool of %d connections)" % POOL_SIZE)
    ax.set_ylabel("jobs/s")
    ax.set_title("Relay throughput vs concurrency (%d ms simulated LLM latency)" % int(LATENCY * 1000))
    ax.grid(True, which="both", alpha=0.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(OUT / "concurrency.png", dpi=120)
    print(f"wrote {OUT / 'concurrency.png'}")


if __name__ == "__main__":
    main()
