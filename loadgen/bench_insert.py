"""Compare ways to insert N jobs into Postgres.

Usage: python loadgen/bench_insert.py [N]
"""
import asyncio
import json
import sys
import time

import asyncpg

DSN = "postgresql://relay:relay@localhost:5432/relay"
N = int(sys.argv[1]) if len(sys.argv) > 1 else 100_000


def make_rows(n):
    return [(f"tenant-{i % 10}", json.dumps({"prompt": f"summarise doc {i}"})) for i in range(n)]


async def naive_autocommit(conn, rows):
    # one statement + one commit per row
    for t, p in rows:
        await conn.execute("INSERT INTO jobs (tenant, payload) VALUES ($1, $2::jsonb)", t, p)


async def naive_one_txn(conn, rows):
    # one statement per row, but a single commit
    async with conn.transaction():
        for t, p in rows:
            await conn.execute("INSERT INTO jobs (tenant, payload) VALUES ($1, $2::jsonb)", t, p)


async def executemany(conn, rows):
    await conn.executemany("INSERT INTO jobs (tenant, payload) VALUES ($1, $2::jsonb)", rows)


async def unnest(conn, rows):
    tenants = [r[0] for r in rows]
    payloads = [r[1] for r in rows]
    await conn.execute(
        "INSERT INTO jobs (tenant, payload) SELECT * FROM unnest($1::text[], $2::jsonb[])",
        tenants, payloads,
    )


async def copy(conn, rows):
    await conn.copy_records_to_table("jobs", records=rows, columns=["tenant", "payload"])


async def main():
    conn = await asyncpg.connect(DSN)
    rows = make_rows(N)
    small = rows[: min(N, 10_000)]  # naive methods are slow; time 10K and extrapolate

    methods = [
        ("naive, autocommit", naive_autocommit, small),
        ("naive, one txn", naive_one_txn, small),
        ("executemany", executemany, rows),
        ("unnest (1 statement)", unnest, rows),
        ("COPY", copy, rows),
    ]
    print(f"{'method':<22}{'rows':>8}{'seconds':>10}{'rows/s':>12}{'est. 100K s':>13}")
    for name, fn, data in methods:
        await conn.execute("TRUNCATE jobs RESTART IDENTITY CASCADE")
        t0 = time.perf_counter()
        await fn(conn, data)
        dt = time.perf_counter() - t0
        rate = len(data) / dt
        print(f"{name:<22}{len(data):>8}{dt:>10.2f}{rate:>12,.0f}{100_000 / rate:>13.1f}")
    await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
