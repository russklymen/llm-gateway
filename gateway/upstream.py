"""Calling providers: bounded queue, retries with jitter, circuit breakers and failover."""
import asyncio
import random
import time
from collections import deque
from dataclasses import dataclass

import httpx

RETRYABLE = {408, 429, 500, 502, 503, 504, 529}


class UpstreamError(Exception):
    def __init__(self, status: int, kind: str, retry_after: float | None = None):
        super().__init__(f"{kind} ({status})")
        self.status, self.kind, self.retry_after = status, kind, retry_after


class QueueFull(Exception):
    pass


class AllProvidersDown(Exception):
    pass


@dataclass(frozen=True)
class Completion:
    text: str
    input_tokens: int
    output_tokens: int
    provider: str = ""
    upstream_ms: float = 0.0


class MessagesProvider:
    """Any endpoint that speaks the Anthropic Messages API, including the mock."""

    def __init__(self, name, base_url, model, price_in, price_out, api_key="", timeout=30.0, max_connections=50, client=None):
        self.name, self.model, self.price_in, self.price_out = name, model, price_in, price_out
        self.client = client or httpx.AsyncClient(base_url=base_url, timeout=timeout, limits=httpx.Limits(max_connections=max_connections, max_keepalive_connections=max_connections))
        self.headers = {"x-api-key": api_key, "anthropic-version": "2023-06-01"}

    def cost(self, tokens_in: int, tokens_out: int) -> int:
        """Micro-dollars, given prices in dollars per million tokens. Rounded up."""
        return -int(-(tokens_in * self.price_in + tokens_out * self.price_out) // 1)

    async def _post(self, path: str, body: dict) -> dict:
        try:
            r = await self.client.post(path, json={"model": self.model, **body}, headers=self.headers)
        except httpx.TimeoutException as e:
            raise UpstreamError(504, "timeout") from e
        except httpx.TransportError as e:
            raise UpstreamError(503, "connection") from e
        if r.status_code != 200:
            kind = {429: "rate_limited", 529: "overloaded"}.get(r.status_code, "server_error" if r.status_code >= 500 else "bad_request")
            hint = r.headers.get("retry-after")
            raise UpstreamError(r.status_code, kind, float(hint) if hint and hint.replace(".", "", 1).isdigit() else None)
        return r.json()

    async def count_tokens(self, body: dict) -> int:
        payload = {k: v for k, v in body.items() if k != "max_tokens"}
        return (await self._post("/v1/messages/count_tokens", payload))["input_tokens"]

    async def complete(self, body: dict) -> Completion:
        d = await self._post("/v1/messages", body)
        text = "".join(b["text"] for b in d["content"] if b["type"] == "text")
        return Completion(text, d["usage"]["input_tokens"], d["usage"]["output_tokens"])


class Breaker:
    """closed -> open when the recent failure rate is high -> half_open probes -> closed again."""

    def __init__(self, window_s=10.0, min_calls=10, threshold=0.5, cooldown_s=5.0, probes_to_close=3, clock=time.monotonic, on_change=None):
        self.window_s, self.min_calls, self.threshold = window_s, min_calls, threshold
        self.cooldown_s, self.probes_to_close, self.clock = cooldown_s, probes_to_close, clock
        self.on_change = on_change or (lambda state: None)
        self.state, self.calls, self.opened_at, self.probing, self.good_probes = "closed", deque(), 0.0, False, 0

    def _set(self, state: str) -> None:
        self.state = state
        self.calls.clear()
        self.good_probes = 0
        if state == "open":
            self.opened_at = self.clock()
        self.on_change(state)

    def allow(self) -> bool:
        if self.state == "open" and self.clock() - self.opened_at >= self.cooldown_s:
            self._set("half_open")
            self.probing = False
        if self.state == "half_open":
            if self.probing:
                return False  # one probe at a time
            self.probing = True
            return True
        return self.state == "closed"

    def record(self, ok: bool | None) -> None:
        """ok=None means the call said nothing about provider health, e.g. a 400."""
        if self.state == "half_open":
            self.probing = False
            if ok is False:
                self._set("open")
            elif ok:
                self.good_probes += 1
                if self.good_probes >= self.probes_to_close:
                    self._set("closed")
        elif self.state == "closed" and ok is not None:
            now = self.clock()
            self.calls.append((now, ok))
            while self.calls and now - self.calls[0][0] > self.window_s:
                self.calls.popleft()
            failures = sum(not good for _, good in self.calls)
            if len(self.calls) >= self.min_calls and failures / len(self.calls) >= self.threshold:
                self._set("open")


class Slots:
    """At most `limit` calls in flight and `max_waiting` queued. Beyond that, fail immediately."""

    def __init__(self, limit: int, max_waiting: int):
        self.sem, self.max_waiting, self.waiting = asyncio.Semaphore(limit), max_waiting, 0

    async def __aenter__(self):
        if self.sem.locked() and self.waiting >= self.max_waiting:
            raise QueueFull
        self.waiting += 1
        try:
            await self.sem.acquire()
        finally:
            self.waiting -= 1

    async def __aexit__(self, *exc):
        self.sem.release()


class Router:
    def __init__(self, providers, slots: Slots, breakers: dict, attempts=3, base=0.1, cap=2.0, max_hint=5.0, on_attempt=None, sleep=asyncio.sleep):
        self.providers, self.slots, self.breakers = providers, slots, breakers
        self.attempts, self.base, self.cap, self.max_hint, self.sleep = attempts, base, cap, max_hint, sleep
        self.on_attempt = on_attempt or (lambda provider, result: None)

    async def complete(self, body: dict) -> Completion:
        for p in self.providers:
            breaker = self.breakers[p.name]
            for i in range(self.attempts):
                async with self.slots:  # released before any backoff sleep
                    if not breaker.allow():
                        break
                    started, health = time.perf_counter(), None
                    try:
                        done = await p.complete(body)
                        health = True
                        self.on_attempt(p.name, "ok")
                        return Completion(done.text, done.input_tokens, done.output_tokens, p.name, (time.perf_counter() - started) * 1000)
                    except UpstreamError as e:
                        self.on_attempt(p.name, e.kind)
                        if e.status not in RETRYABLE:
                            raise  # our request is wrong, so another provider will not help
                        health, error = False, e
                    finally:
                        breaker.record(health)
                if i + 1 < self.attempts:
                    jitter = random.uniform(0, min(self.cap, self.base * 2**i))
                    if error.retry_after is not None and error.retry_after > self.max_hint:
                        break  # told to wait longer than a user will: try the next provider
                    await self.sleep(error.retry_after if error.retry_after is not None else jitter)
        raise AllProvidersDown
