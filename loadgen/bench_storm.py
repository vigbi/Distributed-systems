"""Retry storm (Day 4): same burst, jitter none vs full. Charts requests/s hitting the provider.

Mock provider: 200 req/s limit (excess -> 429), 200 ms latency, no random failures.
Load: 3,000 jobs at once, 500 concurrent workers, backoff base 0.5 s, cap 20 s, 6 attempts.
Needs the mock running: uvicorn mockllm.server:app --port 8001   (restart it after editing)
"""
import asyncio
import csv
import sys
from pathlib import Path

import aiohttp
import asyncpg

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from loadgen.bench_concurrency import reset_jobs  # noqa: E402
from worker.relay_worker import DSN, run  # noqa: E402
from worker.retry import Policy  # noqa: E402

MOCK = "http://127.0.0.1:8001"
JOBS, CONC, LIMIT, DURATION = 3000, 500, 200, 45
OUT = ROOT / "docs" / "results"


async def mock(path, json=None):
    async with aiohttp.ClientSession() as s:
        req = s.post(MOCK + path, json=json) if json is not None else s.get(MOCK + path)
        async with req as r:
            return await r.json()


async def one(jitter):
    await reset_jobs(JOBS)
    await mock("/admin/config", {"latency_median_ms": 200, "latency_sigma": 0.3, "p429": 0, "p5xx": 0,
                                 "p_hang": 0, "rps_limit": LIMIT})
    await mock("/admin/stats?reset=1")
    stats, _ = await run(CONC, Policy(base=0.5, cap=20, max_attempts=6, jitter=jitter),
                         duration=DURATION, pool_size=20)
    per_sec = await mock("/admin/stats")
    conn = await asyncpg.connect(DSN)
    counts = dict(await conn.fetch("SELECT status, count(*) FROM jobs GROUP BY status"))
    await conn.close()
    secs = sorted(int(k) for k in per_sec)
    series = [(s, per_sec[str(s)].get("request", 0), per_sec[str(s)].get("200", 0),
               per_sec[str(s)].get("429", 0)) for s in secs]
    total = sum(r for _, r, _, _ in series)
    ok = sum(o for _, _, o, _ in series)
    print(f"jitter={jitter:4}: provider calls {total:6}, ok {ok}, 429s {total - ok} "
          f"({(total - ok) / max(total, 1):.0%} wasted), peak {max(r for _, r, _, _ in series)}/s, "
          f"done {counts.get('done', 0)}, dead (DLQ) {counts.get('dead', 0)}, pending {counts.get('pending', 0)}")
    return series


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    results = {j: asyncio.run(one(j)) for j in ("none", "full")}
    with open(OUT / "storm.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["jitter", "second", "requests", "ok", "429"])
        for j, rows in results.items():
            w.writerows([j, *r] for r in rows)

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(2, 1, figsize=(9, 6), sharex=True, sharey=True)
    for ax, (j, rows) in zip(axes, results.items()):
        t = [r[0] for r in rows]
        ax.bar(t, [r[2] for r in rows], color="#3b7dd8", label="served (200)", width=0.9)
        ax.bar(t, [r[3] for r in rows], bottom=[r[2] for r in rows], color="#e07b39", label="rejected (429)", width=0.9)
        ax.axhline(LIMIT, color="k", ls="--", lw=1, label=f"provider limit {LIMIT}/s")
        ax.set_title(f"jitter = {j}")
        ax.set_ylabel("requests / s")
        ax.set_yscale("symlog", linthresh=100)
        ax.legend(loc="upper right", fontsize=8)
    axes[-1].set_xlabel("seconds since burst")
    fig.suptitle(f"{JOBS} jobs, {CONC} workers, exponential backoff (base 0.5 s), 6 attempts")
    fig.tight_layout()
    fig.savefig(OUT / "storm.png", dpi=120)
    print("wrote", OUT / "storm.png")


if __name__ == "__main__":
    main()
