# LLM gateway: one abusive customer cannot hurt the others

*Built with Claude, Anthropic's AI assistant, which wrote the code, the tests and this README.*

With one client hammering the gateway at about 560 requests a second, paying customers still had every request served, and their p95 latency stayed under 190 ms.

| | result in each of three runs |
|---|---|
| Pro requests served, no abuser | 100% / 100% / 100% |
| Pro requests served, with abuser | 100% / 100% / 100% |
| Pro p95 latency, no abuser → with abuser | 163→174, 166→183, 173→170 ms |
| Pro requests served while the main provider is down for 6 s | 634/634, 644/644, 659/659 |
| customers over their request or token limit in any window | 0 / 0 / 0 |
| spend by a customer capped at $0.05 | $0.0490 / $0.0489 / $0.0493 |
| gateway overhead, p50 | 10.5 / 10.4 / 10.5 ms |

The second run in full: [bench/results.md](bench/results.md).

## How to read these numbers

- **The providers are mocks** that answer in 50 to 150 ms. No real model was called and no money was spent. Prices and keys in [config.yaml](config.yaml) are made up.
- **Redis is an in-process stand-in** (fakeredis) running the same Lua scripts. Real Redis adds a network round trip and has not been tested.
- Limits use a 10 second window in the load test, so several full windows fit in a minute. The default is 60.
- Everything ran on one Windows PC with one gateway process. The overhead includes the mock's token-count call.

## How it works

```
request -> API key -> early check: already over a limit? -> 429 or 403, no provider call
                              |
                              v
           count tokens -> reserve requests, tokens and worst-case cost (one Lua script)
                              |
                              v
           queue (20 running, 50 waiting, the rest get 503) -> main provider -> backup
                              |
                              v
           refund what was not used -> record cost and metrics
```

- [limits.py](gateway/limits.py): rate limits, monthly quota, daily dollar caps
- [upstream.py](gateway/upstream.py): retries, circuit breaker, queue, failover
- [app.py](gateway/app.py): HTTP endpoints and Prometheus metrics at `/metrics`

## Two problems found and fixed

**The gateway collapsed while the providers sat idle.** In the first load test only 53% of Pro requests were served with no abuser at all, and p95 latency was 5.3 seconds. Profiling showed about 10,500 failed module lookups in 8 seconds: `httpcore` tries to import `sniffio` on each request, and it was not installed. Three changes were made together: installed `sniffio`, sized the connection pool to match the queue, and put token-count calls inside the same queue. The table above is the result. Each change was not measured alone, so the profile points to `sniffio` as the main cause but does not prove its share.

**The textbook token bucket breaks its own limit.** A bucket that holds a full minute's allowance and also refills at that rate lets through nearly double in one minute. Here, bucket size plus one window of refill equals the limit. A test shows the textbook version going over and this one holding.

## Does rejecting early matter?

Yes, for latency. Without the early check, each abusive request costs a token-count call before being refused. Pro p95 was then 325 to 337 ms, against 170 to 183 ms with it. Both versions served every Pro request.

The other choices and known gaps are in [docs/decisions.md](docs/decisions.md).

## Not built

Response caching, streaming, a Grafana dashboard, a queue for deferrable work, and a Docker setup.

## Run it

```powershell
uv venv --python 3.12
uv pip install -r requirements.txt
uv run --no-project python -m pytest -q
uv run --no-project python -m bench.load_test
```

The load test takes about a minute, starts its own servers and stops them. Run it with nothing else busy, because other work on the machine changes the latencies.
