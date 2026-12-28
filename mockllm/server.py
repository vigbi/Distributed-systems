"""Mock LLM provider (Day 4): a fake API that fails on purpose, so Relay can be tested for free.

POST /v1/complete      {"prompt": "...", "max_tokens": 200}
    -> 200 {"text", "input_tokens", "output_tokens"}  after a random latency
    -> 429 / 503 / hang (client times out) / 400, at configurable rates
POST /admin/config     change behaviour at runtime (partial JSON, e.g. {"p429": 0.3})
GET  /admin/config     current behaviour
GET  /admin/stats      requests per second by outcome (for charts); ?reset=1 clears
GET  /admin/billing    what the provider would charge us (Day 6); ?reset=1 clears it and the idempotency cache

Idempotency-Key header (Day 6): a repeated key gets the cached 200 back and is NOT billed again
(like Stripe). Turn off with {"idempotency": false} to see what a provider without it costs you.

Run: uvicorn mockllm.server:app --port 8001
"""
import asyncio
import math
import random
import time
from collections import Counter, defaultdict

from fastapi import FastAPI, Header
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
    idempotency: bool = True            # honour Idempotency-Key: replay cached 200s instead of billing again


cfg = Config()
t_start = time.time()
stats: dict[int, dict[str, int]] = defaultdict(lambda: defaultdict(int))  # second -> outcome -> count
window = {"second": 0, "served": 0}       # fixed 1-second window for rps_limit
idem_cache: dict[str, dict] = {}          # Idempotency-Key -> first successful response
billed_per_key: Counter = Counter()       # how many times we did (and billed) the work for each key
billing = {"billed_calls": 0, "billed_tokens": 0, "replays": 0}


class CompleteIn(BaseModel):
    prompt: str
    max_tokens: int = 200


def record(outcome: str):
    stats[int(time.time() - t_start)][outcome] += 1


@app.post("/v1/complete")
async def complete(body: CompleteIn, idempotency_key: str | None = Header(default=None)):
    record("request")
    if cfg.idempotency and idempotency_key in idem_cache:
        record("replay")
        billing["replays"] += 1
        return idem_cache[idempotency_key]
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
    resp = {"text": "lorem " * min(out, 50), "input_tokens": max(1, len(body.prompt) // 4), "output_tokens": out}
    billing["billed_calls"] += 1          # the work was done: the provider charges for it,
    billing["billed_tokens"] += resp["input_tokens"] + out   # even if the client never sees the answer
    if idempotency_key:
        billed_per_key[idempotency_key] += 1
        if cfg.idempotency:
            idem_cache[idempotency_key] = resp
    return resp


@app.get("/admin/config")
async def get_config():
    return cfg


@app.post("/admin/config")
async def set_config(update: dict):
    global cfg
    cfg = cfg.model_copy(update=update)
    return cfg


@app.get("/admin/billing")
async def get_billing(reset: int = 0):
    out = {**billing, "keys_billed": len(billed_per_key),
           "double_billed": sum(n - 1 for n in billed_per_key.values() if n > 1)}
    if reset:
        billing.update(billed_calls=0, billed_tokens=0, replays=0)
        billed_per_key.clear()
        idem_cache.clear()
    return out


@app.get("/admin/stats")
async def get_stats(reset: int = 0):
    global t_start
    out = {s: dict(v) for s, v in sorted(stats.items())}
    if reset:
        stats.clear()
        t_start = time.time()
    return out
