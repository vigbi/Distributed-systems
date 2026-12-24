# Relay

A durable, multi-tenant LLM batch-job platform built on PostgreSQL (`FOR UPDATE SKIP LOCKED`), with leases, retries, exactly-once effects, rate limiting and fair scheduling. Built day by day; every number below comes from a script in this repo.

## Quick start

```bash
docker compose up -d
docker compose exec -T db psql -U relay < db/schema.sql
python -m venv .venv && .venv/Scripts/activate   # Windows (Linux/macOS: source .venv/bin/activate)
pip install fastapi uvicorn asyncpg
python loadgen/bench_insert.py 100000            # insert benchmark (leaves jobs in the table)
python worker/worker.py                          # drain the queue with one worker
uvicorn app.main:app                             # API: POST /jobs
```

## Results

**Hardware/config:** Windows 10 laptop, Docker Desktop (WSL2), Postgres 16 default config, Python 3.12, asyncpg.

### Insert 100K jobs (`loadgen/bench_insert.py`)

| Method | rows/s | 100K in |
|---|---|---|
| naive INSERT, autocommit | 396 | ~252 s |
| naive INSERT, one transaction | 1,616 | ~62 s |
| `executemany` | 51,360 | 1.9 s |
| `INSERT ... SELECT FROM unnest(...)` | 62,200 | 1.6 s |
| `COPY` | 285,793 | 0.35 s |

### Drain 100K jobs, 1 worker (`worker/worker.py`)

| Variant | Result |
|---|---|
| Claim via primary key only | degrades over time (93, then 62 jobs/s): O(N²), each claim skips all done rows |
| **+ partial index `WHERE status='pending'`** | **100K jobs in 494.5 s (202 jobs/s), steady** |
| + `synchronous_commit = off` (experiment, not durable) | 326 jobs/s (1.75x): commit flush ≈ 40% of per-job time |

## Layout

```
app/       FastAPI API (POST /jobs, batch insert via unnest)
worker/    claim loop (SKIP LOCKED)
db/        schema.sql
loadgen/   benchmarks
journal/   daily notes
recall/    Anki cards
```
