"""Load test against mock providers, about a minute: python -m bench.load_test

Starts its own servers on free ports and stops them at the end. Limits use a 10 second window
instead of 60 so several full windows fit in the run; the code path is the same.
"""
import asyncio
import json
import os
import platform
import random
import socket
import subprocess
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path

import httpx
import numpy as np
import yaml

ROOT = Path(__file__).resolve().parent.parent
WINDOW = 10
PLANS = {
    "free": {"requests_per_window": 20, "tokens_per_window": 4000, "monthly_tokens": 10**7, "daily_usd": 5},
    "pro": {"requests_per_window": 300, "tokens_per_window": 100_000, "monthly_tokens": 10**8, "daily_usd": 50},
    "capped": {"requests_per_window": 300, "tokens_per_window": 100_000, "monthly_tokens": 10**8, "daily_usd": 0.05},
    "burst": {"requests_per_window": 5000, "tokens_per_window": 10**7, "monthly_tokens": 10**8, "daily_usd": 50},
}
CUSTOMERS = {"pro-1": "pro", "pro-2": "pro", "free-1": "free", "abuser": "free", "capped-1": "capped", "burst-1": "burst"}


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def send(client, url, who, results, max_tokens=60):
    t0 = time.perf_counter()
    r = await client.post(f"{url}/v1/generate", json={"prompt": "Where is my order?", "max_tokens": max_tokens}, headers={"x-api-key": who})
    ms = (time.perf_counter() - t0) * 1000
    d = r.json()
    results.append({"who": who, "t": time.time(), "ms": ms, "status": r.status_code, "error": d.get("error"),
                    "provider": d.get("provider"), "upstream_ms": d.get("upstream_ms"), "retry_after": r.headers.get("retry-after")})


async def paced(client, url, who, rate, seconds, results):
    """Open loop: keeps arriving on schedule even if the gateway slows down."""
    end, tasks = time.perf_counter() + seconds, []
    while time.perf_counter() < end:
        tasks.append(asyncio.create_task(send(client, url, who, results)))
        await asyncio.sleep(random.expovariate(rate))
    await asyncio.gather(*tasks)


async def abuse(url, seconds):
    results, end = [], time.perf_counter() + seconds
    async with httpx.AsyncClient(timeout=30) as client:
        async def loop():
            while time.perf_counter() < end:
                await send(client, url, "abuser", results)
        await asyncio.gather(*(loop() for _ in range(20)))
    print(json.dumps(results))


async def phase(url, seconds, abuser=False):
    results, proc = [], None
    if abuser:  # its own process, so its load does not slow down the clients we are timing
        proc = await asyncio.create_subprocess_exec(sys.executable, "-m", "bench.load_test", "--abuse", url, str(seconds), cwd=ROOT, stdout=subprocess.PIPE, limit=2**28)
    async with httpx.AsyncClient(timeout=30, limits=httpx.Limits(max_connections=400)) as c:
        jobs = [paced(c, url, "pro-1", 20, seconds, results), paced(c, url, "pro-2", 20, seconds, results),
                paced(c, url, "free-1", 1, seconds, results), paced(c, url, "capped-1", 10, seconds, results)]
        out = await asyncio.gather(*jobs, proc.communicate() if proc else asyncio.sleep(0))
    return results + (json.loads(out[-1][0]) if proc else [])


def pct(rows, key="ms"):
    v = [r[key] for r in rows]
    return f"{np.percentile(v, 50):.0f} / {np.percentile(v, 95):.0f}" if v else "n/a"


def pro(rows):
    return [r for r in rows if r["who"].startswith("pro")]


def served(rows):
    return [r for r in rows if r["status"] == 200]


def worst_window(entries, value):
    """Largest total in any window, measured from the gateway's own request log."""
    entries = sorted(entries, key=lambda e: e["at"])
    best, start, total = 0, 0, 0
    for e in entries:
        total += value(e)
        while entries[start]["at"] <= e["at"] - WINDOW:
            total -= value(entries[start])
            start += 1
        best = max(best, total)
    return best


async def wait_ready(client, urls):
    for url in urls:
        for _ in range(200):
            try:
                if (await client.get(f"{url}/health")).status_code == 200:
                    break
            except httpx.TransportError:
                await asyncio.sleep(0.1)
        else:
            raise RuntimeError(f"{url} did not start")


async def main():
    tmp = Path(tempfile.mkdtemp(prefix="gateway-bench-"))
    m1, m2, g1, g2 = (f"http://127.0.0.1:{free_port()}" for _ in range(4))
    procs = []

    def serve(url, target, **env):
        args = [sys.executable, "-m", "uvicorn", target, "--port", url.rsplit(":", 1)[1], "--log-level", "error", "--no-access-log"]
        procs.append(subprocess.Popen(args + (["--factory"] if "from_env" in target else []), cwd=ROOT, env={**os.environ, **env}))

    def config(name, early_reject):
        cfg = {"redis_url": "fake://", "window_s": WINDOW, "company_daily_usd": 1000, "concurrency": 20, "max_waiting": 50, "plans": PLANS,
               "customers": {c: {"key": c, "plan": p} for c, p in CUSTOMERS.items()}, "early_reject": early_reject,
               "providers": [{"name": "primary", "base_url": m1, "model": "mock-large", "price_in": 3, "price_out": 15},
                             {"name": "backup", "base_url": m2, "model": "mock-small", "price_in": 4, "price_out": 20}],
               "breaker": {"window_s": 5, "min_calls": 10, "threshold": 0.5, "cooldown_s": 2, "probes_to_close": 3},
               "request_log": str(tmp / f"{name}.jsonl")}
        (tmp / f"{name}.yaml").write_text(yaml.safe_dump(cfg), "utf-8")
        return str(tmp / f"{name}.yaml")

    try:
        serve(m1, "mock.upstream:app")
        serve(m2, "mock.upstream:app")
        serve(g1, "gateway.app:from_env", GATEWAY_CONFIG=config("main", True))
        serve(g2, "gateway.app:from_env", GATEWAY_CONFIG=config("late", False))
        async with httpx.AsyncClient(timeout=30, limits=httpx.Limits(max_connections=400)) as ctl:
            await wait_ready(ctl, [m1, m2, g1, g2])
            calm = await phase(g1, 11)
            abused = await phase(g1, 11, abuser=True)
            late = await phase(g2, 11, abuser=True)

            # Primary goes down for 6 seconds, then recovers.
            outage = asyncio.create_task(phase(g1, 15))
            await asyncio.sleep(3)
            down = time.time()
            await ctl.post(f"{m1}/chaos", json={"error_rate": 1.0})
            await asyncio.sleep(6)
            up = time.time()
            await ctl.post(f"{m1}/chaos", json={"error_rate": 0.0})
            outage = await outage
            moves = [m for m in (await ctl.get(f"{g1}/breakers")).json()["transitions"] if m["t"] >= down]

            burst = []
            await asyncio.gather(*(send(ctl, g1, "burst-1", burst) for _ in range(300)))
        log = [json.loads(x) for x in (tmp / "main.jsonl").read_text("utf-8").splitlines()]
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait()

    overhead = [r["ms"] - r["upstream_ms"] for r in served(pro(calm))]
    abuse_codes = Counter(r["status"] for r in abused if r["who"] == "abuser")
    abuse_429 = [r for r in abused if r["who"] == "abuser" and r["status"] == 429]
    out_pro = pro(outage)
    full = [r for r in burst if r["error"] == "queue_full"]
    lines = ["# Load test", "", f"{platform.platform()}, {os.cpu_count()} logical cores. Mock providers (50 to 150 ms), in-process Redis stand-in, {WINDOW} s limit window.", "",
             "## Pro customers with and without an abusive client", "",
             "| run | Pro requests | Pro served | not served because | Pro p50 / p95 ms | abuser attempts/s |", "|---|---|---|---|---|---|"]
    for name, rows in (("no abuser", calm), ("abuser, early reject (shipped)", abused), ("abuser, reject after token count", late)):
        a = sum(r["who"] == "abuser" for r in rows)
        why = dict(Counter(r["error"] for r in pro(rows) if r["error"])) or "n/a"
        lines.append(f"| {name} | {len(pro(rows))} | {len(served(pro(rows))) / len(pro(rows)):.1%} | {why} | {pct(served(pro(rows)))} | {a / 11:.0f} |")
    lines += ["", f"Gateway overhead with no abuser (client time minus upstream time), p50 / p95: {np.percentile(overhead, 50):.1f} / {np.percentile(overhead, 95):.1f} ms. This includes the mock's token-count call.",
              f"Abuser responses: {dict(abuse_codes)}. 429s carrying Retry-After: {sum(r['retry_after'] is not None for r in abuse_429)}/{len(abuse_429)}.", "",
              f"## Most served in any {WINDOW} s window, from the gateway's request log", "",
              "| customer | requests / limit | tokens / limit | over? |", "|---|---|---|---|"]
    violations = 0
    for who, plan in CUSTOMERS.items():
        mine = [e for e in log if e["customer"] == who]
        rq, tk = worst_window(mine, lambda e: 1), worst_window(mine, lambda e: e["tokens"])
        over = rq > PLANS[plan]["requests_per_window"] or tk > PLANS[plan]["tokens_per_window"]
        violations += over
        lines.append(f"| {who} | {rq} / {PLANS[plan]['requests_per_window']} | {tk} / {PLANS[plan]['tokens_per_window']} | {'YES' if over else 'no'} |")
    spent = sum(e["cost_microusd"] for e in log if e["customer"] == "capped-1") / 1e6
    lines += ["", f"Daily cap: capped-1 spent ${spent:.4f} of ${PLANS['capped']['daily_usd']:.2f}.", "",
              "## Primary provider down for 6 seconds", "",
              f"Pro requests served: {len(served(out_pro))}/{len(out_pro)} ({len(served(out_pro)) / len(out_pro):.2%}). Served by: {dict(Counter(r['provider'] for r in served(out_pro)))}.",
              f"Pro p50 / p95 ms during the outage: {pct([r for r in served(out_pro) if down <= r['t'] <= up])}.", "", "Breaker, in seconds after the outage began (it ended at {:.1f}):".format(up - down), ""]
    lines += [f"- {m['t'] - down:5.2f}  {m['provider']} {m['state']}" for m in moves]
    lines += ["", "## 300 requests at once, 20 slots and 50 queue places", "",
              f"Served {len(served(burst))}, rejected with queue_full {len(full)}. Time to reject, p50 / p95: {pct(full)} ms.", ""]
    report = "\n".join(lines)
    (Path(sys.argv[1]) if sys.argv[1:] else ROOT / "bench" / "results.md").write_text(report, "utf-8")
    print(report)
    sys.exit(1 if violations or spent > PLANS["capped"]["daily_usd"] else 0)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--abuse"]:
        asyncio.run(abuse(sys.argv[2], float(sys.argv[3])))
    else:
        asyncio.run(main())
