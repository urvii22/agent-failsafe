50 tasks per cell. Each cell: duplicate actions / half-finished tasks.

| Failure injected | Naive retries | Idempotency keys only | Failsafe engine |
|---|---|---|---|
| none | 0 / 0 | 0 / 0 | 0 / 0 |
| lose_request | 0 / 0 | 0 / 0 | 0 / 0 |
| lose_response | 33 / 17 | 20 / 0 | 0 / 0 |
| error_after | 27 / 23 | 16 / 0 | 0 / 0 |
| crash_before_call | 0 / 37 | 0 / 0 | 0 / 0 |
| crash_after_call | 0 / 39 | 11 / 0 | 0 / 0 |
| refuse | 0 / 36 | 0 / 36 | 0 / 0 |
| duplicate_delivery | 32 / 0 | 15 / 0 | 15 / 0 |
| **Total** | **92 / 152** | **62 / 36** | **15 / 0** |

Median time per task with no faults: naive 14.1 ms, keys 13.4 ms, engine 22.4 ms.
Median time to finish after a crash, including process start and the 1.5 s lease wait: 1.7 s (crash_before_call), 1.7 s (crash_after_call).
