"""Mock LLM provider (Day 4): a fake API that fails on purpose, so Relay can be tested for free.

POST /v1/complete      {"prompt": "...", "max_tokens": 200}
    -> 200 {"text", "input_tokens", "output_tokens"}  after a random latency
    -> 429 / 503 / hang (client times out) / 400, at configurable rates
POST /admin/config     change behaviour at runtime (partial JSON, e.g. {"p429": 0.3})
GET  /admin/config     current behaviour
GET  /admin/stats      requests per second by outcome (for charts); ?reset=1 clears

Run: uvicorn mockllm.server:app --port 8001
"""
import asyncio
import math
import random
import time
from collections import defaultdict

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel

app = FastAPI(title="mock LLM")


class Config(BaseModel):
    latency_median_ms: float = 200      # typical call
    latency_sigma: float = 0.5          # lognormal spread: bigger = fatter slow tail
    p429: float = 0.0                   # rate limited
    p5xx: float = 0.0                   # 503 overloaded
    p_hang: float = 0.0                 # never answers in time -> client timeout
    hang_s: float = 60.0
    max_prompt_chars: int = 20_000      # longer prompt -> 400 (permanent error)
    rps_limit: int = 0                  # >0: serve at most this many requests per wall-clock second, 429 the rest


cfg = Config()
t_start = time.time()
stats: dict[int, dict[str, int]] = defaultdict(lambda: defaultdict(int))  # second -> outcome -> count
window = {"second": 0, "served": 0}       # fixed 1-second window for rps_limit


class CompleteIn(BaseModel):
    prompt: str
    max_tokens: int = 200


def record(outcome: str):
    stats[int(time.time() - t_start)][outcome] += 1


@app.post("/v1/complete")
async def complete(body: CompleteIn):
    record("request")
    if len(body.prompt) > cfg.max_prompt_chars:
        record("400")
        return JSONResponse({"error": "prompt too long"}, status_code=400)
    if cfg.rps_limit:
        sec = int(time.time())
        if window["second"] != sec:
            window.update(second=sec, served=0)
        if window["served"] >= cfg.rps_limit:
            record("429")
            return JSONResponse({"error": "rate limited"}, status_code=429, headers={"Retry-After": "1"})
        window["served"] += 1
    r = random.random()
    if r < cfg.p429:
        record("429")
        return JSONResponse({"error": "rate limited"}, status_code=429, headers={"Retry-After": "1"})
    if r < cfg.p429 + cfg.p5xx:
        record("503")
        return JSONResponse({"error": "overloaded"}, status_code=503)
    if r < cfg.p429 + cfg.p5xx + cfg.p_hang:
        record("hang")
        await asyncio.sleep(cfg.hang_s)
    latency = cfg.latency_median_ms / 1000 * math.exp(random.gauss(0, cfg.latency_sigma))
    await asyncio.sleep(latency)
    out = random.randint(20, body.max_tokens)
    record("200")
    return {"text": "lorem " * min(out, 50), "input_tokens": max(1, len(body.prompt) // 4), "output_tokens": out}


@app.get("/admin/config")
async def get_config():
    return cfg


@app.post("/admin/config")
async def set_config(update: dict):
    global cfg
    cfg = cfg.model_copy(update=update)
    return cfg


@app.get("/admin/stats")
async def get_stats(reset: int = 0):
    global t_start
    out = {s: dict(v) for s, v in sorted(stats.items())}
    if reset:
        stats.clear()
        t_start = time.time()
    return out
