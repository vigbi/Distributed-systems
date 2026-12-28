"""Consistency checker (Day 6): every invariant below must be 0. Run it any time; exit code 1 on a violation.

Exactly-once EFFECTS means: each done job has exactly one result and exactly one charge, and nothing
else has either. Attempts tell us what we may have paid the provider for (cost, not correctness).

Usage: python faults/check_consistency.py [--drained]   (--drained: also require no pending/running jobs)
"""
import argparse
import asyncio
import os
import sys

import asyncpg

DSN = os.environ.get("RELAY_DSN", "postgresql://relay:relay@localhost:5432/relay")

INVARIANTS = {   # name -> SQL returning a count that must be 0
    "double_charge": "SELECT count(*) FROM (SELECT job_id FROM usage_ledger GROUP BY job_id HAVING count(*) > 1) x",
    "double_result": "SELECT count(*) FROM (SELECT job_id FROM results GROUP BY job_id HAVING count(*) > 1) x",
    "done_without_result": "SELECT count(*) FROM jobs j WHERE status = 'done' "
                           "AND NOT EXISTS (SELECT 1 FROM results r WHERE r.job_id = j.id)",
    "done_without_charge": "SELECT count(*) FROM jobs j WHERE status = 'done' "
                           "AND NOT EXISTS (SELECT 1 FROM usage_ledger l WHERE l.job_id = j.id)",
    "charge_without_done": "SELECT count(*) FROM usage_ledger l JOIN jobs j ON j.id = l.job_id WHERE j.status <> 'done'",
    "result_without_done": "SELECT count(*) FROM results r JOIN jobs j ON j.id = r.job_id WHERE j.status <> 'done'",
    "charge_tokens_mismatch": "SELECT count(*) FROM usage_ledger l JOIN results r USING (job_id) "
                              "WHERE (l.input_tokens, l.output_tokens) <> (r.input_tokens, r.output_tokens)",
    "dead_without_dlq": "SELECT count(*) FROM jobs j WHERE status = 'dead' "
                        "AND NOT EXISTS (SELECT 1 FROM dlq d WHERE d.job_id = j.id)",
    "dlq_without_dead": "SELECT count(*) FROM dlq d JOIN jobs j ON j.id = d.job_id WHERE j.status <> 'dead'",
    "attempt_log_mismatch": "SELECT count(*) FROM jobs j WHERE j.attempts <> "
                            "(SELECT count(*) FROM attempts a WHERE a.job_id = j.id)",
}
DRAINED = {      # only meaningful once all work has stopped
    "lost_jobs": "SELECT count(*) FROM jobs WHERE status NOT IN ('done', 'dead')",
    "open_attempts": "SELECT count(*) FROM attempts WHERE finished_at IS NULL",
}


async def check(conn, drained=False) -> dict:
    out = {name: await conn.fetchval(sql) for name, sql in INVARIANTS.items()}
    if drained:
        out.update({name: await conn.fetchval(sql) for name, sql in DRAINED.items()})
    return out


async def info(conn) -> dict:
    row = await conn.fetchrow("""
        SELECT (SELECT count(*) FROM jobs) AS jobs,
               (SELECT count(*) FROM jobs WHERE status = 'done') AS done,
               (SELECT count(*) FROM jobs WHERE status = 'dead') AS dead,
               (SELECT count(*) FROM usage_ledger) AS ledger_rows,
               (SELECT coalesce(sum(cost_micros), 0) FROM usage_ledger) AS billed_micros,
               (SELECT count(*) FROM attempts) AS attempts,
               (SELECT count(*) FROM attempts WHERE outcome = 'orphaned') AS orphaned_attempts""")
    return dict(row)


async def main(drained):
    conn = await asyncpg.connect(DSN)
    res, inf = await check(conn, drained), await info(conn)
    await conn.close()
    print(inf)
    for k, v in res.items():
        print(f"  {'OK  ' if v == 0 else 'FAIL'} {k:24} {v}")
    bad = {k: v for k, v in res.items() if v}
    print("FAIL" if bad else "PASS: all invariants hold")
    return 1 if bad else 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--drained", action="store_true")
    sys.exit(asyncio.run(main(ap.parse_args().drained)))
