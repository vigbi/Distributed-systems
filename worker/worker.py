"""Single worker: claim one job at a time with SKIP LOCKED, mark it done, commit.

Usage: python worker/worker.py
"""
import asyncio
import os
import time

import asyncpg

DSN = "postgresql://relay:relay@localhost:5432/relay"

CLAIM = """
SELECT id FROM jobs
WHERE status = 'pending'
ORDER BY id
LIMIT 1
FOR UPDATE SKIP LOCKED
"""

COMPLETE = """
UPDATE jobs
SET status = 'done', attempts = attempts + 1
WHERE id = $1
"""


async def main():
    conn = await asyncpg.connect(DSN)
    if os.environ.get("SYNC_COMMIT") == "off":  # experiment only: don't wait for WAL flush
        await conn.execute("SET synchronous_commit = off")
        print("synchronous_commit = off")
    pending = await conn.fetchval("SELECT count(*) FROM jobs WHERE status = 'pending'")
    print(f"pending jobs: {pending:,}")

    done = 0
    t0 = time.perf_counter()
    while True:
        async with conn.transaction():          # BEGIN ... COMMIT
            job_id = await conn.fetchval(CLAIM)  # lock one row
            if job_id is None:
                break                            # queue empty
            # (real work would happen here: call the LLM)
            await conn.execute(COMPLETE, job_id)
        done += 1
        if done % 10_000 == 0:
            print(f"  {done:,} done, {done / (time.perf_counter() - t0):,.0f} jobs/s")

    dt = time.perf_counter() - t0
    print(f"1 worker drained {done:,} jobs in {dt:.1f} s ({done / dt:,.0f} jobs/s)")
    await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
