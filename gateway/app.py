"""POST /v1/generate: key -> plan -> reserve -> queue -> provider -> settle."""
import json
import math
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path

import yaml
from fastapi import FastAPI, Header, Response
from fastapi.responses import JSONResponse
from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel, Field

from gateway.limits import Limiter, Plan
from gateway.upstream import AllProvidersDown, Breaker, MessagesProvider, QueueFull, Router, Slots, UpstreamError

STATUS = {"rate_limited_requests": 429, "rate_limited_tokens": 429, "quota_exceeded": 403, "daily_cap_reached": 403, "company_cap_reached": 503}
BREAKER_LEVEL = {"closed": 0, "half_open": 1, "open": 2}


class Generate(BaseModel):
    prompt: str = Field(min_length=1, max_length=200_000)
    max_tokens: int = Field(default=256, ge=1, le=8192)


def connect_redis(url: str):
    if url == "fake://":  # in-process stand-in for demos and tests; runs the same Lua
        from fakeredis import FakeAsyncRedis

        return FakeAsyncRedis()
    from redis.asyncio import Redis

    return Redis.from_url(url)


def create_app(cfg: dict, redis=None, providers=None, clock=time.time) -> FastAPI:
    redis = redis or connect_redis(os.environ.get("REDIS_URL", cfg.get("redis_url", "fake://")))
    plans = {n: Plan(n, **p) for n, p in cfg["plans"].items()}
    customers = {c["key"]: (cid, plans[c["plan"]]) for cid, c in cfg["customers"].items()}
    providers = providers or [
        MessagesProvider(**{k: v for k, v in p.items() if k != "api_key_env"}, max_connections=cfg["concurrency"], api_key=os.environ.get(p.get("api_key_env", ""), ""))
        for p in cfg["providers"]
    ]
    limiter = Limiter(redis, cfg["company_daily_usd"], cfg.get("window_s", 60), clock=clock)

    reg = CollectorRegistry()
    requests = Counter("gateway_requests", "Requests by outcome", ["plan", "outcome"], registry=reg)
    latency = Histogram("gateway_latency_seconds", "Served request latency", ["plan"], registry=reg)
    spend = Counter("gateway_spend_usd", "Settled spend", ["customer"], registry=reg)
    tokens = Counter("gateway_tokens", "Tokens served", ["customer", "kind"], registry=reg)
    attempts = Counter("gateway_upstream_attempts", "Upstream calls by result", ["provider", "result"], registry=reg)
    breaker_state = Gauge("gateway_breaker_state", "0 closed, 1 half open, 2 open", ["provider"], registry=reg)
    queue = Gauge("gateway_queue_waiting", "Requests waiting for an upstream slot", registry=reg)

    transitions: list[dict] = []

    def on_change(name):
        def record(state):
            breaker_state.labels(name).set(BREAKER_LEVEL[state])
            transitions.append({"t": time.time(), "provider": name, "state": state})
            del transitions[:-200]
        return record

    for p in providers:
        breaker_state.labels(p.name).set(0)
    slots = Slots(cfg["concurrency"], cfg["max_waiting"])
    queue.set_function(lambda: slots.waiting)
    breakers = {p.name: Breaker(**cfg.get("breaker", {}), on_change=on_change(p.name)) for p in providers}
    router = Router(providers, slots, breakers, on_attempt=lambda p, r: attempts.labels(p, r).inc(), **cfg.get("retry", {}))

    log = open(cfg["request_log"], "a", encoding="utf-8", buffering=1) if cfg.get("request_log") else None

    @asynccontextmanager
    async def lifespan(_):
        yield
        for p in providers:
            await p.client.aclose()
        await redis.aclose()
        if log:
            log.close()

    app = FastAPI(title="Multi-tenant LLM gateway", lifespan=lifespan)

    async def estimate(body: dict) -> int:
        """Ask each provider in turn. If none can count, over-reserve: a token is at least one byte."""
        for p in providers:
            if breakers[p.name].state == "closed":
                try:
                    async with slots:  # counting is an upstream call too, so it shares the limit
                        return await p.count_tokens(body)
                except UpstreamError:
                    continue
        return len(body["messages"][0]["content"].encode()) + 64

    @app.post("/v1/generate")
    async def generate(req: Generate, x_api_key: str = Header(default="")):
        started = time.perf_counter()
        if x_api_key not in customers:
            requests.labels("none", "unauthorized").inc()
            return JSONResponse({"error": "unauthorized"}, 401)
        customer, plan = customers[x_api_key]

        def reject(code: str, status: int, headers: dict | None = None):
            requests.labels(plan.name, code).inc()
            return JSONResponse({"error": code}, status, headers)

        def limited(code: str, wait_ms: int, left: int):
            return reject(code, 429, {"Retry-After": str(max(1, math.ceil(wait_ms / 1000))), "X-RateLimit-Remaining": str(left)})

        if cfg.get("early_reject", True) and (wait_ms := await limiter.request_wait_ms(customer, plan)):
            return limited("rate_limited_requests", wait_ms, 0)

        body = {"max_tokens": req.max_tokens, "messages": [{"role": "user", "content": req.prompt}]}
        try:
            tokens_in = await estimate(body)
        except QueueFull:
            return reject("queue_full", 503, {"Retry-After": "1"})
        reserve_tokens = tokens_in + req.max_tokens
        if reserve_tokens > limiter.max_request_tokens(plan):
            return reject("request_too_large", 413)  # would never fit, so do not say "retry"
        # Failover may land on any provider, so reserve at the dearest price.
        reserve_cost = max(p.cost(tokens_in, req.max_tokens) for p in providers)
        code, wait_ms, left, hold = await limiter.reserve(customer, plan, reserve_tokens, reserve_cost)
        if hold is None:
            return limited(code, wait_ms, left) if STATUS[code] == 429 else reject(code, STATUS[code])

        used_tokens = used_cost = 0
        try:
            done = await router.complete(body)
            used_tokens = done.input_tokens + done.output_tokens
            used_cost = next(p for p in providers if p.name == done.provider).cost(done.input_tokens, done.output_tokens)
        except QueueFull:
            return reject("queue_full", 503, {"Retry-After": "1"})
        except AllProvidersDown:
            return reject("upstream_unavailable", 503, {"Retry-After": "5"})
        except UpstreamError as e:
            return reject("upstream_rejected", 502 if e.status >= 500 or e.status in (401, 403) else 400)
        finally:
            await limiter.settle(hold, used_tokens, used_cost)

        requests.labels(plan.name, "served").inc()
        latency.labels(plan.name).observe(time.perf_counter() - started)
        spend.labels(customer).inc(used_cost / 1e6)
        tokens.labels(customer, "input").inc(done.input_tokens)
        tokens.labels(customer, "output").inc(done.output_tokens)
        if log:
            log.write(json.dumps({"at": hold.at, "customer": customer, "tokens": used_tokens, "cost_microusd": used_cost, "provider": done.provider}) + "\n")
        return JSONResponse(
            {"text": done.text, "provider": done.provider, "usage": {"input_tokens": done.input_tokens, "output_tokens": done.output_tokens},
             "cost_usd": used_cost / 1e6, "upstream_ms": round(done.upstream_ms, 2)},
            headers={"X-RateLimit-Remaining": str(left)})

    @app.get("/metrics")
    async def metrics():
        return Response(generate_latest(reg), media_type="text/plain; version=0.0.4")

    @app.get("/breakers")
    async def breaker_view():
        return {"now": {n: b.state for n, b in breakers.items()}, "transitions": transitions}

    @app.get("/health")
    async def health():
        return {"ok": True}

    return app


def from_env() -> FastAPI:
    """uvicorn --factory gateway.app:from_env"""
    path = Path(os.environ.get("GATEWAY_CONFIG", Path(__file__).resolve().parent.parent / "config.yaml"))
    return create_app(yaml.safe_load(path.read_text("utf-8")))
