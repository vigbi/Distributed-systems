"""Relay API.

POST /jobs          batch submit (up to 10K jobs per call)
GET  /jobs/{id}     status, attempts, result or DLQ error
GET  /metrics       Prometheus: queue depth by status, DLQ size, oldest ready job's age
GET  /healthz

Run: uvicorn app.main:app --port 8000      Env: RELAY_DSN
"""
import asyncio
import json
import os
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, HTTPException
from prometheus_client import Gauge, make_asgi_app
from pydantic import BaseModel, Field

DSN = os.environ.get("RELAY_DSN", "postgresql://relay:relay@localhost:5432/relay")

QUEUE_DEPTH = Gauge("relay_queue_depth", "Jobs by status", ["status"])
DLQ_SIZE = Gauge("relay_dlq_size", "Rows in the dead-letter queue")
OLDEST_READY_S = Gauge("relay_oldest_ready_age_seconds", "Age of the oldest job that is ready to run")


async def sample_queue(pool):
    """Refresh queue gauges every 2 s (a full count is too slow to run on every scrape at 1M+ rows)."""
    while True:
        try:
            async with pool.acquire() as conn:
                counts = dict(await conn.fetch("SELECT status, count(*) FROM jobs GROUP BY status"))
                for status in ("pending", "running", "done", "dead"):
                    QUEUE_DEPTH.labels(status).set(counts.get(status, 0))
                DLQ_SIZE.set(await conn.fetchval("SELECT count(*) FROM dlq"))
                OLDEST_READY_S.set(await conn.fetchval(
                    "SELECT coalesce(extract(epoch FROM now() - min(run_at)), 0) FROM jobs "
                    "WHERE status = 'pending' AND run_at <= now()"))
        except Exception as e:  # keep sampling through DB hiccups
            print("queue sampler:", e)
        await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await asyncpg.create_pool(DSN, min_size=1, max_size=10)
    sampler = asyncio.create_task(sample_queue(app.state.pool))
    yield
    sampler.cancel()
    await app.state.pool.close()


app = FastAPI(title="Relay", lifespan=lifespan)
app.mount("/metrics", make_asgi_app())


class JobIn(BaseModel):
    tenant: str
    payload: dict


class BatchIn(BaseModel):
    jobs: list[JobIn] = Field(max_length=10_000)


@app.get("/healthz")
async def healthz():
    async with app.state.pool.acquire() as conn:
        await conn.fetchval("SELECT 1")
    return {"ok": True}


@app.post("/jobs")
async def submit_jobs(batch: BatchIn):
    tenants = [j.tenant for j in batch.jobs]
    payloads = [json.dumps(j.payload) for j in batch.jobs]
    async with app.state.pool.acquire() as conn:
        ids = await conn.fetch(
            "INSERT INTO jobs (tenant, payload) "
            "SELECT * FROM unnest($1::text[], $2::jsonb[]) RETURNING id",
            tenants, payloads,
        )
    return {"inserted": len(ids), "first_id": ids[0]["id"] if ids else None}


@app.get("/jobs/{job_id}")
async def get_job(job_id: int):
    async with app.state.pool.acquire() as conn:
        row = await conn.fetchrow(
            """SELECT j.id, j.tenant, j.status, j.attempts, j.created_at, j.last_error,
                      r.output, r.input_tokens, r.output_tokens, r.latency_s
               FROM jobs j LEFT JOIN results r ON r.job_id = j.id
               WHERE j.id = $1""", job_id)
    if row is None:
        raise HTTPException(404, "job not found")
    job = {k: row[k] for k in ("id", "tenant", "status", "attempts", "created_at")}
    if row["status"] == "done":
        job["result"] = {k: row[k] for k in ("output", "input_tokens", "output_tokens", "latency_s")}
    elif row["last_error"]:
        job["last_error"] = row["last_error"]
    return job
