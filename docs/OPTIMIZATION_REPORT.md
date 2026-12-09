# Optimization and hardening report

Basis: the Phase 1 audit (`ENGINEERING_AUDIT_REPORT.md`). This round implements the approved subset. Every claim
below is labelled **measured** (I ran it), **tested** (an automated test proves it) or **reasoned** (by reading
code, not measured). All benchmark numbers are from the **mock model** on a 2-CPU sandbox (see "What these numbers
are not").

## 1. What was changed

| ID | Change | Where | Evidence |
|---|---|---|---|
| P1 | One shared, self-healing Redis connection per component (rate limiter, budget, exact cache, semantic cache) instead of a new TCP connection per command; 2 s connect and response timeouts | `src/cache/conn.rs`, `redis.rs`, `semantic.rs`, `budget/mod.rs`, `rate_limit/redis.rs` | **Measured**: 2,150 -> 5 new Redis connections for 400 requests. **Tested**: 50 calls share 1 connection; unreachable Redis fails fast and is retried later |
| P2 | Cap on concurrent upstream inferences (`MAX_INFLIGHT_INFERENCES`, default 8; 4 in the prod compose). A request waits up to `INFERENCE_QUEUE_TIMEOUT_MS` (2 s), then gets `503 overloaded` with `Retry-After`. Batch items wait up to 120 s instead | `services/completion.rs` | **Tested**: second request is rejected while the first runs, the first is unharmed, the slot is free afterwards; HTTP 503 carries `Retry-After` |
| P3 | Single-flight lock is released when a request is cancelled (client disconnect), through a drop guard; the inference slot is returned too | `services/completion.rs` (`LockGuard`) | **Tested**: lock exists while the model works, is gone shortly after the task is aborted, slot returned |
| P7 | Database pool settings from the environment: `DB_MAX_CONNECTIONS`, `DB_MIN_CONNECTIONS`, `DB_ACQUIRE_TIMEOUT_SECONDS`, `DB_IDLE_TIMEOUT_SECONDS`, `DB_MAX_LIFETIME_SECONDS` | `main.rs` | Reasoned; invalid values stop startup |
| P10 | `/metrics` (Prometheus text format, admin key required, blocked by Caddy): HTTP in-flight, HTTP requests by route template and status class, HTTP / completion / upstream / DB-write latency histograms, cache requests by layer, completion errors by code, upstream retries, in-flight inferences, overload rejections, auth failures and throttles, DB write errors, batch rows purged. No ids or prompts are ever labels. No new dependency | `src/metrics.rs`, `services/ollama.rs` | **Tested** (needs admin key; series present; no prompt or request id in output) and **measured** live through the real stack |
| S1 | Dev compose: every port bound to `127.0.0.1`, Redis password required, "development only" banner | `docker-compose.yml` | `docker compose config` checked |
| S2 | Batch prompts and answers are deleted after `BATCH_RETENTION_DAYS` (default 7, minimum 1) by one worker every 10 minutes; queued and running rows are never touched | `batch/mod.rs` | **Tested** |
| S3 | Production Redis requires a password (`REDIS_PASSWORD`, compose refuses to start without it); the gateway refuses to start in production if `REDIS_URL` has no password or a weak/placeholder one (`ALLOW_UNAUTHENTICATED_REDIS=true` overrides); the Redis URL (which holds the password) is no longer printed in error messages | `deploy/docker-compose.prod.yml`, `services/ollama.rs`, `cache/conn.rs` | **Tested** (unit) and **measured** (real password-protected Redis, refusals checked on the real binary) |
| S4 | Failed-login throttle: `AUTH_FAIL_LIMIT_PER_MINUTE` (default 20) per client address (right-most `X-Forwarded-For`, which Caddy sets), checked before any database lookup; returns 429 with `Retry-After`; memory bounded at 10,000 tracked addresses | `auth/throttle.rs`, `auth/middleware.rs` | **Tested**; **measured** live through Caddy (429 after the limit) |
| - | `tools/benchmark.py` now also reports p99 | `tools/benchmark.py` | |

Also: a new test dependency-free regression for every item above (15 new tests, 145 in total, 6 consecutive clean
runs with no `.env` and `--locked`). `cargo fmt` was run on the whole project, so some untouched files show
formatting-only differences.

## 2. Before and after (mock model, 400 requests, concurrency 8, caches on, 3 runs each)

| Metric | Before | After |
|---|---|---|
| New Redis connections per run | 2,147 / 2,149 / 2,152 | 5 / 5 / 5 |
| Requests per second | 69.6, 70.7, 70.3 | 71.6, 70.8, 71.0 |
| p50 latency (ms) | 167.6, 167.2, 167.2 | 165.2, 166.8, 166.5 |
| p95 latency (ms) | 179.7, 173.5, 175.2 | 172.4, 174.5, 175.8 |
| p99 latency (ms) | not reported by the old script | 190.1 (one run) |
| Gateway RSS (MB) | 20 | 21 |
| Postgres connections open | 8 | 5 |
| Errors | 0 | 0 |

**Reading this honestly:** the connection saving is real and large. **Latency and throughput did not change
measurably**: the differences are inside run-to-run noise (about 1 rps, a few ms), because the mock model's fixed
delay (about 165 ms) dominates and Redis is on the same machine. I do **not** claim a latency improvement. On a
remote Redis, or under real load, fewer handshakes should help; that is *reasoned*, not measured, and it is what
the real-Ollama test below is for.

## 3. What these numbers are not

* The model is a fake with fixed sleeps, so this measures the **gateway overhead**, not LLM speed.
* 2 CPUs shared by the gateway, Postgres, Redis, the mock and the load generator.
* Cache hit rate is a property of the synthetic workload (about 36% here), not of real traffic.
* No CPU-percent figure was recorded, only RSS.
* Nothing here was run on a GPU or a real model: the sandbox cannot reach model registries and has no GPU. See
  `docs/REAL_OLLAMA_BENCHMARK.md` for how to produce those numbers.

## 4. What was deliberately not done, and why

| ID | Item | Reason |
|---|---|---|
| P4 | Batched/async cost-row writer | Average cache-hit latency is about 8 ms including the insert; no evidence the insert matters. A buffer also risks losing rows on a crash. Revisit only if `gateway_db_write_duration_seconds` shows it |
| P5, P6, P8 | Semantic scan, parallel embedding, pre-serialized hits | Need a real embedding model baseline first; cap of 200 entries per context keeps the scan small |
| P9 | In-process key-record cache | The throttle (S4) removes the flood risk; a cache would delay revocation |
| P11, P12, P13 | Three clock/header `unwrap`s, clone cleanup, batch poll interval | Cannot fail in practice / no profile showing cost; not touched without evidence |
| - | Structured JSON logging with `tracing` | Would add dependencies. Metrics cover observability for now; logs remain plain lines without prompts or keys |
| S5 | Second loopback-only listener for admin routes | Caddy already returns 404 for `/v1/admin/*` and `/metrics`; keep as a future hardening step |
| S6, S7 | Log field allow-list, `EXPOSE_DEBUG_HEADERS` | Low risk; not done |
| S8, S10 | `cargo audit`, image scan | **Not run** (tools not installed here). Add to CI |

## 5. Remaining bottlenecks and risks

* Real inference latency is unknown until it is measured on Ollama (see the guide).
* The throttle keys on client address: several users behind one NAT share a budget of 20 failures per minute, and
  while an address is throttled even a valid key from it gets 429 (this stops an attacker from mixing in one valid
  key). Raise `AUTH_FAIL_LIMIT_PER_MINUTE` for large offices.
* `MAX_INFLIGHT_INFERENCES` must be tuned to the hardware. Too high recreates the overload; too low rejects
  traffic that the hardware could serve.
* The batch lane shares the inference slots with interactive traffic; a large batch can delay interactive requests
  by up to the interactive queue timeout.
* ~~A pre-existing batch test shared a table with other tests~~ **Fixed (Dec 9):** it failed on GitHub Actions because
  CI runs more tests in parallel than a 2-CPU sandbox. Batch tests now claim only their own client's rows and the
  tests that start workers or use the queue run one at a time. Verified: 12/12 runs pass at 2 to 32 test threads
  (the old tests failed in 5 of 6 runs at 4 or more threads).
