# Load test

Windows-11-10.0.26300-SP0, 20 logical cores. Mock providers (50 to 150 ms), in-process Redis stand-in, 10 s limit window.

## Pro customers with and without an abusive client

| run | Pro requests | Pro served | not served because | Pro p50 / p95 ms | abuser attempts/s |
|---|---|---|---|---|---|
| no abuser | 422 | 100.0% | n/a | 115 / 166 | 0 |
| abuser, early reject (shipped) | 443 | 100.0% | n/a | 121 / 183 | 566 |
| abuser, reject after token count | 499 | 100.0% | n/a | 232 / 337 | 264 |

Gateway overhead with no abuser (client time minus upstream time), p50 / p95: 10.4 / 23.6 ms. This includes the mock's token-count call.
Abuser responses: {429: 6208, 200: 21}. 429s carrying Retry-After: 6208/6208.

## Most served in any 10 s window, from the gateway's request log

| customer | requests / limit | tokens / limit | over? |
|---|---|---|---|
| pro-1 | 220 / 300 | 9346 / 100000 | no |
| pro-2 | 225 / 300 | 9782 / 100000 | no |
| free-1 | 17 / 20 | 771 / 4000 | no |
| abuser | 19 / 20 | 596 / 4000 | no |
| capped-1 | 103 / 300 | 4251 / 100000 | no |
| burst-1 | 213 / 5000 | 9175 / 10000000 | no |

Daily cap: capped-1 spent $0.0489 of $0.05.

## Primary provider down for 6 seconds

Pro requests served: 644/644 (100.00%). Served by: {'primary': 334, 'backup': 310}.
Pro p50 / p95 ms during the outage: 124 / 304.

Breaker, in seconds after the outage began (it ended at 6.0):

-  1.14  primary open
-  3.15  primary half_open
-  3.15  primary open
-  5.16  primary half_open
-  5.17  primary open
-  7.19  primary half_open
-  7.46  primary closed

## 300 requests at once, 20 slots and 50 queue places

Served 213, rejected with queue_full 87. Time to reject, p50 / p95: 250 / 388 ms.
