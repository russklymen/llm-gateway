"""Per-customer limits. Every check and charge happens in one atomic Lua script.

Money is kept in integer micro-dollars. A price of $3 per million tokens is 3 micro-dollars per
token, so cost = tokens * price with no floating point drift in Redis.
"""
import math
import time
from dataclasses import dataclass

RESERVE = """
-- KEYS: 1 request bucket, 2 token bucket, 3 month tokens, 4 customer day spend, 5 company day spend
-- ARGV: 1 now_ms, 2 req_cap, 3 req_rate, 4 tok_cap, 5 tok_rate, 6 tokens, 7 month_limit,
--       8 cost, 9 customer_limit, 10 company_limit (-1 = exempt), 11 month_ttl, 12 day_ttl
local now = tonumber(ARGV[1])
local function level(key, cap, rate)
  local b = redis.call('HMGET', key, 'level', 'ts')
  local ts = tonumber(b[2]) or now
  return math.min(cap, (tonumber(b[1]) or cap) + math.max(0, now - ts) / 1000 * rate)
end
local req_cap, req_rate = tonumber(ARGV[2]), tonumber(ARGV[3])
local tok_cap, tok_rate = tonumber(ARGV[4]), tonumber(ARGV[5])
local tokens, cost = tonumber(ARGV[6]), tonumber(ARGV[8])
local reqs, toks = level(KEYS[1], req_cap, req_rate), level(KEYS[2], tok_cap, tok_rate)

if (tonumber(redis.call('GET', KEYS[3])) or 0) + tokens > tonumber(ARGV[7]) then return {'quota_exceeded', 0, 0} end
if (tonumber(redis.call('GET', KEYS[4])) or 0) + cost > tonumber(ARGV[9]) then return {'daily_cap_reached', 0, 0} end
local company = tonumber(ARGV[10])
if company >= 0 and (tonumber(redis.call('GET', KEYS[5])) or 0) + cost > company then return {'company_cap_reached', 0, 0} end
if reqs < 1 then return {'rate_limited_requests', math.ceil((1 - reqs) / req_rate * 1000), 0} end
if toks < tokens then return {'rate_limited_tokens', math.ceil((tokens - toks) / tok_rate * 1000), math.floor(reqs)} end

redis.call('HSET', KEYS[1], 'level', tostring(reqs - 1), 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(req_cap / req_rate * 1000) + 1000)
redis.call('HSET', KEYS[2], 'level', tostring(toks - tokens), 'ts', now)
redis.call('PEXPIRE', KEYS[2], math.ceil(tok_cap / tok_rate * 1000) + 1000)
redis.call('INCRBY', KEYS[3], tokens); redis.call('EXPIRE', KEYS[3], ARGV[11])
redis.call('INCRBY', KEYS[4], cost); redis.call('EXPIRE', KEYS[4], ARGV[12])
redis.call('INCRBY', KEYS[5], cost); redis.call('EXPIRE', KEYS[5], ARGV[12])
return {'ok', 0, math.floor(reqs - 1)}
"""

PEEK = """
-- KEYS: 1 request bucket. ARGV: 1 now_ms, 2 cap, 3 rate. Reads only: ms until one request fits.
local b = redis.call('HMGET', KEYS[1], 'level', 'ts')
if not b[1] then return 0 end
local have = tonumber(b[1]) + math.max(0, tonumber(ARGV[1]) - tonumber(b[2])) / 1000 * tonumber(ARGV[3])
if have >= 1 then return 0 end
return math.ceil((1 - have) / tonumber(ARGV[3]) * 1000)
"""

REFUND = """
-- KEYS as above. ARGV: 1 tokens to give back, 2 cost to give back, 3 tok_cap
local level = tonumber(redis.call('HGET', KEYS[2], 'level'))
if level then redis.call('HSET', KEYS[2], 'level', tostring(math.min(tonumber(ARGV[3]), level + tonumber(ARGV[1])))) end
redis.call('DECRBY', KEYS[3], ARGV[1])
redis.call('DECRBY', KEYS[4], ARGV[2])
redis.call('DECRBY', KEYS[5], ARGV[2])
return 1
"""


@dataclass(frozen=True)
class Plan:
    name: str
    requests_per_window: int
    tokens_per_window: int
    monthly_tokens: int
    daily_usd: float
    company_cap_exempt: bool = False


def bucket(limit: int, burst: float, window_s: float) -> tuple[float, float]:
    """Capacity and refill rate such that capacity + one window of refill == limit.

    The usual choice (capacity = limit, refill = limit per window) lets a customer spend a full
    bucket and then a full window of refill: almost twice the limit inside one window.
    """
    cap = max(1.0, limit * burst)
    return cap, (limit - cap) / window_s


@dataclass
class Reservation:
    keys: list[str]
    tokens: int
    cost: int
    token_cap: float
    at: float  # when the limits were charged


class Limiter:
    def __init__(self, redis, company_daily_usd: float, window_s: float = 60, request_burst=0.2, token_burst=0.5, clock=time.time):
        self.redis, self.window_s, self.clock = redis, window_s, clock
        self.company = round(company_daily_usd * 1e6)
        self.request_burst, self.token_burst = request_burst, token_burst
        self._reserve = redis.register_script(RESERVE)
        self._refund = redis.register_script(REFUND)
        self._peek = redis.register_script(PEEK)

    def max_request_tokens(self, plan: Plan) -> int:
        return math.floor(bucket(plan.tokens_per_window, self.token_burst, self.window_s)[0])

    async def request_wait_ms(self, customer: str, plan: Plan) -> int:
        """Cheap early check, so a client over its request limit never costs an upstream call."""
        cap, rate = bucket(plan.requests_per_window, self.request_burst, self.window_s)
        return int(await self._peek(keys=[f"req:{customer}"], args=[int(self.clock() * 1000), cap, rate]))

    async def reserve(self, customer: str, plan: Plan, tokens: int, cost: int):
        """Returns (code, retry_after_ms, requests_remaining, Reservation or None)."""
        now = self.clock()
        t = time.gmtime(now)
        day, month = time.strftime("%Y%m%d", t), time.strftime("%Y%m", t)
        keys = [f"req:{customer}", f"tok:{customer}", f"month:{customer}:{month}", f"day:{customer}:{day}", f"day:_company:{day}"]
        rc, rr = bucket(plan.requests_per_window, self.request_burst, self.window_s)
        tc, tr = bucket(plan.tokens_per_window, self.token_burst, self.window_s)
        code, wait, left = await self._reserve(keys=keys, args=[
            int(now * 1000), rc, rr, tc, tr, tokens, plan.monthly_tokens, cost, round(plan.daily_usd * 1e6),
            -1 if plan.company_cap_exempt else self.company, 32 * 86400, 2 * 86400])
        code = code.decode() if isinstance(code, bytes) else code
        return code, int(wait), int(left), Reservation(keys, tokens, cost, tc, now) if code == "ok" else None

    async def settle(self, r: Reservation, used_tokens: int, used_cost: int) -> None:
        """Give back whatever was reserved but not used."""
        await self._refund(keys=r.keys, args=[max(0, r.tokens - used_tokens), max(0, r.cost - used_cost), r.token_cap])
