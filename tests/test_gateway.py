import asyncio

import httpx
import pytest
from fakeredis import FakeAsyncRedis

from gateway.app import create_app
from gateway.limits import Limiter, Plan, bucket
from gateway.upstream import AllProvidersDown, Breaker, Completion, QueueFull, Router, Slots, UpstreamError

PLAN = Plan("p", requests_per_window=20, tokens_per_window=4000, monthly_tokens=10**9, daily_usd=1000)


class Clock:
    def __init__(self, t=1_800_000_000.0):
        self.t = t

    def __call__(self):
        return self.t


class FakeProvider:
    """Plays back a script of statuses; repeats the last one."""

    def __init__(self, name="a", script=(200,), price_in=3, price_out=15, out=10, delay=0.0):
        self.name, self.script, self.calls = name, list(script), 0
        self.price_in, self.price_out, self.out, self.delay = price_in, price_out, out, delay
        self.client = httpx.AsyncClient()

    def cost(self, i, o):
        return i * self.price_in + o * self.price_out

    async def count_tokens(self, body):
        return 10

    async def complete(self, body):
        status = self.script[min(self.calls, len(self.script) - 1)]
        self.calls += 1
        await asyncio.sleep(self.delay)
        if status != 200:
            raise UpstreamError(status, "x")
        return Completion("hi", 10, self.out)


def app_for(providers, plan=None, company=1000, clock=None, **extra):
    plan = {"requests_per_window": 1000, "tokens_per_window": 10**6, "monthly_tokens": 10**9, "daily_usd": 1000, **(plan or {})}
    cfg = {"company_daily_usd": company, "concurrency": 10, "max_waiting": 10, "plans": {"p": plan, "t": {**plan, "company_cap_exempt": True}},
           "customers": {"c1": {"key": "k1", "plan": "p"}, "c2": {"key": "k2", "plan": "p"}, "t1": {"key": "kt", "plan": "t"}},
           "retry": {"base": 0.0}, **extra}
    app = create_app(cfg, redis=FakeAsyncRedis(), providers=providers, clock=clock or Clock())
    return httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://t")


def call(client, key="k1", max_tokens=100):
    return client.post("/v1/generate", json={"prompt": "hello", "max_tokens": max_tokens}, headers={"x-api-key": key})


def run(coro):
    return asyncio.run(coro)


# --- limits ---

def most_in_any_window(times, window):
    return max(sum(1 for u in times if t <= u < t + window) for t in times)


@pytest.mark.parametrize("full_burst,expected_ok", [(False, True), (True, False)])
def test_no_window_exceeds_the_limit(full_burst, expected_ok, monkeypatch):
    """The textbook bucket (capacity = limit) nearly doubles the limit. Ours does not."""

    async def go():
        clock, served = Clock(), []
        lim = Limiter(FakeAsyncRedis(), 1e6, 60, clock=clock)
        for _ in range(1800):  # hammer every 100 ms for three minutes
            if (await lim.reserve("c", PLAN, 1, 1))[0] == "ok":
                served.append(clock.t)
            clock.t += 0.1
        return most_in_any_window(served, 60)

    if full_burst:
        monkeypatch.setattr("gateway.limits.bucket", lambda limit, burst, window: (limit, limit / window))
    worst = run(go())
    assert (worst <= 20) is expected_ok, worst


def test_bucket_arithmetic():
    cap, rate = bucket(100, 0.2, 60)
    assert cap + rate * 60 == pytest.approx(100)


def test_concurrent_reservations_cannot_overspend():
    async def go():
        lim = Limiter(FakeAsyncRedis(), 1e6, clock=Clock())
        plan = Plan("p", 10**6, 10**9, 10**9, daily_usd=0.001)  # 1000 micro-dollars
        codes = [r[0] for r in await asyncio.gather(*(lim.reserve("c", plan, 1, 30) for _ in range(200)))]
        return codes.count("ok"), int(await lim.redis.get([k async for k in lim.redis.scan_iter("day:c:*")][0]))

    assert run(go()) == (33, 990)


def test_settle_returns_unused_tokens_and_money():
    async def go():
        lim = Limiter(FakeAsyncRedis(), 1e6, clock=Clock())
        hold = (await lim.reserve("c", PLAN, 2000, 500))[3]
        assert (await lim.reserve("c", PLAN, 2000, 500))[0] == "rate_limited_tokens"
        await lim.settle(hold, 100, 20)
        code = (await lim.reserve("c", PLAN, 1900, 0))[0]
        return code, int(await lim.redis.get(hold.keys[3])), int(await lim.redis.get(hold.keys[2]))

    assert run(go()) == ("ok", 20, 2000)


def test_rejected_request_consumes_nothing():
    async def go():
        lim = Limiter(FakeAsyncRedis(), 1e6, clock=Clock())
        await lim.reserve("c", PLAN, 2000, 5)
        before = await lim.redis.hgetall("req:c"), await lim.redis.hgetall("tok:c")
        assert (await lim.reserve("c", PLAN, 50, 5))[0] == "rate_limited_tokens"
        return before == (await lim.redis.hgetall("req:c"), await lim.redis.hgetall("tok:c"))

    assert run(go())


# --- HTTP behaviour ---

def test_auth_validation_and_success():
    async def go():
        c = app_for([FakeProvider()])
        assert (await call(c, key="nope")).status_code == 401
        assert (await call(c, max_tokens=0)).status_code == 422
        ok = await call(c)
        assert ok.status_code == 200 and ok.json()["cost_usd"] == pytest.approx((10 * 3 + 10 * 15) / 1e6)

    run(go())


def test_rate_limit_has_retry_after_and_waiting_that_long_works():
    async def go():
        clock = Clock()
        c = app_for([FakeProvider()], {"requests_per_window": 20}, clock=clock)
        codes = [(await call(c)).status_code for _ in range(5)]
        assert codes == [200, 200, 200, 200, 429]
        r = await call(c)
        clock.t += int(r.headers["retry-after"])
        assert (await call(c)).status_code == 200
        assert (await call(c, key="k2")).status_code == 200  # another customer is unaffected

    run(go())


def test_client_over_its_request_limit_costs_no_upstream_calls():
    async def go():
        p = FakeProvider()
        counted = []
        p.count_tokens = lambda body: counted.append(1) or asyncio.sleep(0, 10)
        c = app_for([p], {"requests_per_window": 20})
        codes = [(await call(c)).status_code for _ in range(10)]
        assert codes.count(429) == 6 and len(counted) == p.calls == 4

    run(go())


def test_too_large_request_is_413_not_429():
    async def go():
        c = app_for([FakeProvider()], {"tokens_per_window": 1000})
        assert (await call(c, max_tokens=600)).status_code == 413

    run(go())


def test_daily_cap_stops_spend_below_the_line_and_resets_next_day():
    async def go():
        clock = Clock()
        c = app_for([FakeProvider(out=100)], {"daily_usd": 0.01}, clock=clock)
        spent, last = 0.0, None
        for _ in range(20):
            last = await call(c)
            if last.status_code == 200:
                spent += last.json()["cost_usd"]
        assert last.status_code == 403 and last.json()["error"] == "daily_cap_reached"
        assert 0.008 < spent <= 0.01
        clock.t += 86400
        assert (await call(c)).status_code == 200

    run(go())


def test_monthly_quota_and_company_cap():
    async def go():
        c = app_for([FakeProvider()], {"monthly_tokens": 150})
        assert (await call(c)).status_code == 200
        assert (await call(c, max_tokens=130)).json()["error"] == "quota_exceeded"
        c = app_for([FakeProvider()], company=0.0001)
        assert (await call(c)).json()["error"] == "company_cap_reached"
        assert (await call(c, key="kt")).status_code == 200  # team plan is exempt

    run(go())


def test_failed_calls_are_refunded():
    async def go():
        c = app_for([FakeProvider(script=[529] * 3 + [200])], {"daily_usd": 0.0016})  # room for one reservation
        assert (await call(c)).status_code == 503
        assert (await call(c)).status_code == 200

    run(go())


# --- upstream ---

def router(providers, slots=None, **kw):
    return Router(providers, slots or Slots(10, 10), {p.name: Breaker() for p in providers}, base=0.0, **kw)


def test_retries_then_fails_over_but_never_retries_a_400():
    async def go():
        a, b = FakeProvider("a", [529]), FakeProvider("b")
        assert (await router([a, b]).complete({})).provider == "b" and a.calls == 3
        a, b = FakeProvider("a", [400]), FakeProvider("b")
        with pytest.raises(UpstreamError):
            await router([a, b]).complete({})
        assert (a.calls, b.calls) == (1, 0)
        with pytest.raises(AllProvidersDown):
            await router([FakeProvider("a", [503]), FakeProvider("b", [429])]).complete({})

    run(go())


def test_full_queue_fails_fast():
    async def go():
        r = router([FakeProvider(delay=0.05)], Slots(1, 2))
        got = await asyncio.gather(*(r.complete({}) for _ in range(6)), return_exceptions=True)
        assert sum(isinstance(g, QueueFull) for g in got) == 3
        assert sum(isinstance(g, Completion) for g in got) == 3

    run(go())


def test_breaker_life_cycle():
    clock = Clock(0.0)
    seen = []
    b = Breaker(min_calls=4, cooldown_s=5, probes_to_close=2, clock=clock, on_change=seen.append)
    for ok in (True, True, False, False):
        assert b.allow()
        b.record(ok)
    assert b.state == "open" and not b.allow()
    clock.t = 5
    assert b.allow() and not b.allow()  # exactly one probe
    b.record(False)
    assert b.state == "open" and not b.allow()
    clock.t = 10
    for _ in range(2):
        assert b.allow()
        b.record(True)
    assert b.state == "closed"
    assert seen == ["open", "half_open", "open", "half_open", "closed"]


def test_neutral_probe_result_does_not_wedge_the_breaker():
    clock = Clock(0.0)
    b = Breaker(min_calls=1, cooldown_s=1, clock=clock)
    b.record(False)
    clock.t = 1
    assert b.allow()
    b.record(None)
    assert b.allow()
