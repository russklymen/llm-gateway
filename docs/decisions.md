# Decisions

**Bucket size plus refill equals the limit.** The usual token bucket (capacity = limit, refill = limit per minute) allows a full bucket and then a full minute of refill: nearly double the limit in one minute. `test_no_window_exceeds_the_limit` shows the usual version breaking the limit and this one holding. The cost is a smaller burst: 20% of the request limit and 50% of the token limit.

**One script checks every limit.** Separate checks could charge a customer's request bucket and then reject them on tokens. One Lua script charges everything or nothing.

**Reserve the worst case, then refund.** Input tokens plus `max_tokens` are reserved at the dearest provider's price before the call. Some requests that would have fit get rejected, but spend cannot pass the cap. The guide's version has the same tradeoff.

**Order of checks: monthly quota, daily caps, then rate limits.** The first answer a client gets should be the one that matters most. Retrying in two seconds is useless advice to someone out of quota.

**Error codes.** 429 means wait and retry, and always carries Retry-After. 403 means waiting a few seconds will not help (quota or daily cap). 413 means this request can never fit. 503 means our side is full or down.

**Team customers are exempt from the company cap**, as the guide specifies. Their own daily cap still applies, so total spend can pass the company cap by at most the sum of the team caps.

**Breakers live in each gateway process, limits live in Redis.** Limits must be shared or they are wrong. A breaker that is per process reacts a little slower across several instances, and keeps working when Redis does not.

**If Redis is down, requests fail.** This protects the budget at the cost of availability. Today that shows up as a 500, not a clean 503.

## Known gaps

- A call that times out may still be billed by the provider. The gateway refunds it, so real spend could be higher than recorded.
- If a token reservation made in one window is refunded in the next, a customer could briefly get slightly more than their token limit. The load test looks for this and has not seen it.
- Limits use the gateway's clock, so several instances need synchronised clocks.
