"""Relay API. Run: uvicorn app.main:app --reload"""
import json
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI
from pydantic import BaseModel, Field

DSN = "postgresql://relay:relay@localhost:5432/relay"


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await asyncpg.create_pool(DSN, min_size=1, max_size=10)
    yield
    await app.state.pool.close()


app = FastAPI(title="Relay", lifespan=lifespan)


class JobIn(BaseModel):
    tenant: str
    payload: dict


class BatchIn(BaseModel):
    jobs: list[JobIn] = Field(max_length=10_000)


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
