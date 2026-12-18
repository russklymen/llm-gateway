"""A fake Messages API, so load tests cost nothing. POST /chaos changes how badly it behaves."""
import asyncio
import os
import random

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

app = FastAPI()
chaos = {"error_rate": float(os.environ.get("ERROR_RATE", 0)), "status": 529, "min_ms": 50, "max_ms": 150}


def count(body: dict) -> int:
    return sum(len(m["content"]) for m in body["messages"]) // 4 + 8


@app.post("/chaos")
async def set_chaos(request: Request):
    chaos.update(await request.json())
    return chaos


@app.get("/health")
async def health():
    return {"ok": True}


@app.post("/v1/messages/count_tokens")
async def count_tokens(request: Request):
    return {"input_tokens": count(await request.json())}


@app.post("/v1/messages")
async def messages(request: Request):
    body = await request.json()
    if random.random() < chaos["error_rate"]:
        return JSONResponse({"type": "error", "error": {"type": "overloaded_error"}}, chaos["status"])
    await asyncio.sleep(random.uniform(chaos["min_ms"], chaos["max_ms"]) / 1000)
    out = random.randint(1, body["max_tokens"])
    return {"type": "message", "role": "assistant", "model": body["model"], "stop_reason": "end_turn",
            "content": [{"type": "text", "text": "mock " * min(out, 20)}],
            "usage": {"input_tokens": count(body), "output_tokens": out}}
