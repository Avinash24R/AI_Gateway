# AI Gateway: Phase 1 engineering and security audit

Scope: the repository as it is now (about 7,500 lines of Rust, 130 tests). **No project file was modified.** This
report is the only output of Phase 1. Nothing here is implemented until you approve it.

**Evidence labels.** *Measured* = I ran the real binary and counted. *Code* = found by reading the code; not yet
proven at runtime. I have **not** benchmarked latency, throughput, CPU or memory, so no performance gain is claimed
anywhere below. The only measurement taken is the Redis connection count in finding P1 (Redis and the mock model
on localhost, release build).

## 1. Architecture as found

`Client -> Caddy -> Axum -> request-id -> auth (env keys, then hashed DB keys) -> rate limit (Redis token bucket)
-> handler -> cache plan (basic or TIRAC) -> exact cache -> semantic cache (embedding via Ollama) -> token budget
-> single-flight lock -> Ollama (one shared reqwest client, 3 s connect / 60 s total, bounded retries, escalation
small->large) -> write caches -> cost row to Postgres -> response`. Batch lane: Postgres queue, `SKIP LOCKED`
workers (default 1). Persisted: metadata only in `chat_requests`; prompts and answers only in `batch_jobs` and in Redis.

Strengths worth keeping: single shared HTTP client with timeouts; bounded retries inside one deadline; 256 KB body
limit; fail-closed auth and rate limiting; tenant-isolated, HMAC-keyed cache keys; startup validation; graceful
shutdown; prompts and answers are not written to `chat_requests` or to logs.

## 2. Performance and reliability findings

| ID | Problem | Current implementation | Performance impact | Recommended solution | Expected benefit | Risk | Evidence |
|---|---|---|---|---|---|---|---|
| P1 | **A new Redis TCP connection for every Redis call** | 18 call sites call `client.get_multiplexed_async_connection()` each time (rate limit, budget, cache get/set, namespace, lock, semantic) | **Measured: about 10 new connections per cache-miss request and about 2 per exact-hit request** (201 and 41 for 20 requests each). Each is a TCP handshake plus a task; on a remote Redis it adds round trips on every request | One long-lived `redis::aio::ConnectionManager` (same crate, add its feature flag) per component, cloned cheaply; auto-reconnect | Far fewer connections and handshakes; latency effect must be benchmarked before claiming | Low-medium (reconnect behaviour must be tested) | Measured |
| P2 | **No cap on concurrent upstream calls, no backpressure** | Every request calls Ollama directly; only a per-client rate limit exists | Under load all requests hit one CPU/GPU model server together; latency for everyone rises; a burst can exhaust memory in Ollama | Semaphore for in-flight inferences (env `MAX_INFLIGHT_INFERENCES`), bounded wait, then `503` + `Retry-After`; global concurrency limit layer | Predictable latency; overload fails fast instead of timing out | Medium (choose sane defaults; tests) | Code |
| P3 | **Cancellation does not release the single-flight lock** | The lock is released by an explicit call after the upstream returns; no `Drop` guard | If a client disconnects mid-inference, Axum drops the handler; the lock stays until its TTL (180 s). Identical requests wait up to 30 s, then get `503` | RAII guard that releases the lock on drop (spawned bounded cleanup), and propagate cancellation to the reqwest call (already dropped with the future) | No stuck waiters after disconnects | Medium | Code (to be proven with a cancellation test) |
| P4 | **Cost row is written inline on the response path** | `Recorder::save(...).await` runs one INSERT before returning, including for cache hits | One DB round trip added to every response; DB slowness slows every request | Bounded `mpsc` channel plus one batching writer task; flush on shutdown; counter for dropped rows | Removes DB latency from the request path; fewer, larger inserts | Medium (a crash can lose buffered rows; the buffer must be small and flushed on shutdown) | Code |
| P5 | **Semantic lookup is a linear scan that fetches and parses everything** | `LRANGE` all keys, `MGET` all entries, JSON-parse each embedding, dot product, per request (up to `SEMANTIC_CACHE_MAX_ENTRIES`, default 200 per context) | Cost grows with entries and embedding size; parsing floats from JSON is the heaviest part | Keep the cap; store vectors compactly (binary) or move to pgvector/ANN only if entry counts grow; measure first | Lower CPU per lookup | Medium | Code |
| P6 | **Embedding call is serial and on the miss path** | Embedding (up to 8 s timeout) runs before the upstream call | Adds a full model round trip to every semantic miss | Run the embedding concurrently with the budget check; skip semantic when the embedder is slow (circuit breaker) | Lower miss latency | Medium | Code |
| P7 | **Database pool is fixed and not configurable** | `max_connections(8)`, 5 s acquire timeout, no min/idle/lifetime settings | Auth lookups, cost writes and batch workers share 8 connections; no tuning without a rebuild | `DB_MAX_CONNECTIONS`, `DB_MIN_CONNECTIONS`, idle and max-lifetime settings, sized against Postgres `max_connections=30` in prod | Predictable pool behaviour | Low | Code |
| P8 | **Exact hit decodes and re-encodes JSON** | `GET` string -> `ChatResponse` -> new id/timestamp -> serialize again | Extra CPU per hit | Cache a pre-serialized body and patch id/created, or keep as is if profiling shows it is minor | Small CPU saving per hit | Low | Code |
| P9 | **Per-request DB lookup for `gw_` keys** | One indexed query per request | One round trip per request; a flood of fake `gw_` tokens reaches Postgres (see S4) | Short-TTL in-process cache of valid key records and a negative cache for unknown ones (revocation lag equals the TTL) | Fewer DB queries | Low-medium (revocation delay) | Code |
| P10 | **No metrics, no structured logs** | `println!`/`eprintln!` only | Cannot see latency, hit ratio, retries or in-flight counts | `tracing` with JSON output; `/metrics` (Prometheus) bound to the loopback/admin side with low-cardinality labels | Observability, which is also the prerequisite for proving any other change | Low | Code |
| P11 | **`unwrap`/`expect` in non-test code** | `completion.rs:191` and `ollama.rs:391` (system clock), `ollama.rs:525` (header parse), startup `expect`s | The clock ones cannot realistically fail; a panic would still drop a request | Replace the three request-path ones with fallible handling; startup `expect`s become startup errors | Rule compliance, no behaviour change | Low | Code |
| P12 | **Unnecessary cloning** | About 40 `.clone()` sites in the request path (responses stored in caches, request copies, state) | Small next to network and model time | **Do not touch before profiling.** Only fix clones the profile shows | Likely negligible | Low | Code |
| P13 | **Batch lane defaults** | 1 worker, polling every 1-3 s, 50 items per batch | Fine for the demo; the polling adds idle DB load | Make the interval configurable; leave defaults | Minor | Low | Code |

Indexes (Phase 5 preview): `chat_requests` already has `created_at` and `(client_id, created_at)`; `batch_jobs` has
claim and batch indexes; `api_keys.key_hash` is unique. No new index is proposed yet; I will run `EXPLAIN` on the
usage queries first and only add an index with a measured reason.

## 3. Security review (user safety first)

Overall: the **request path is safe by design** (tenant-isolated keys, trusted scopes, no prompt or answer text in
logs or in `chat_requests`). The risks are in **where customer content rests** and in **deployment defaults**.

| ID | Severity | Finding | Why it matters | Fix |
|---|---|---|---|---|
| S1 | **High (dev file only)** | `docker-compose.yml` publishes Postgres (5433, 5434), Redis (6379) and the gateway on all interfaces, with the default password `rust_ai_password`, **Redis without a password and with `appendonly yes`** | If anyone runs the dev file on a server, cached model answers (customer content) are readable and writable by anyone on the network and are written to disk. The production file does not do this | Bind dev ports to `127.0.0.1`; take passwords from `.env`; Redis `requirepass`; put a loud comment "development only" at the top |
| S2 | **High** | **Batch prompts and answers are kept forever** in `batch_jobs.request` and `.response` (no `DELETE` or retention anywhere in the code) | Customer content accumulates in Postgres and in its backups; a database leak would expose all of it | Retention job (`BATCH_RETENTION_DAYS`, default 7) that deletes finished batches; optional delete-after-fetch; document it |
| S3 | **Medium** | Cached answers sit in Redis in plaintext, and Redis has no password even in production (it is only on the private Docker network, no persistence, 64 MB cap) | Anyone who gets onto that network, or a compromised container, reads cached answers | Redis `requirepass` (secret in `.env`), keep the network internal, keep persistence off, short TTLs; optionally encrypt cached bodies with a key derived from the HMAC secret |
| S4 | **Medium** | **Failed authentication is not throttled.** Rate limiting runs after auth, and each `gw_` token costs one Postgres query | Key guessing is impractical (256-bit keys), but a flood of fake `gw_` tokens becomes a database load attack | Per-IP throttle before the DB lookup (in process, or Caddy rate limiting), short negative cache for unknown keys |
| S5 | **Medium** | The gateway has no separate admin network: admin endpoints share the port and rely on the admin key plus Caddy returning 404 | One misconfigured proxy would expose key creation to the internet | Keep Caddy block; add a startup check that warns if the admin key is shorter than 32 chars; optionally bind admin routes to a second loopback-only listener |
| S6 | Low | Error text from Redis/SQL/HTTP libraries is logged with `{err}`; no prompt text was found in any log line | A library error could include a host name or similar. No secret or prompt was found | Structured logging with an allow-list of fields; redact URLs |
| S7 | Low | Response headers reveal the model name, route reason and notional cost (`x-gateway-*`) | Minor information disclosure to the caller about the gateway's internals (own traffic only) | `EXPOSE_DEBUG_HEADERS=false` option for external customers |
| S8 | Info | Dependency vulnerability scan **not run** (`cargo-audit` is not installed here) | Unknown | Add `cargo audit` to CI (RustSec database) and run it in Phase 8 |
| S9 | Info | Prompts are sent to Ollama over plain HTTP inside the Docker network | Acceptable on a private bridge; **if `OLLAMA_BASE_URL` ever points at a third party, customer data leaves your control** | Document it; refuse `http://` non-private hosts in production |
| S10 | Info | Container image not scanned | Unknown | Scan with Trivy in CI |

Already good, by test or by reading: API keys compared in constant time; DB keys stored only as SHA-256 hashes and
revocable; tenant, scope and namespace in every cache key; `tenant_id` in the body rejected; request ids are server
generated (no log injection); cache headers validated; usage endpoints scoped to the caller; non-root container;
Redis and Postgres not published in the production file; Caddy sets security headers and hides admin routes.

## 4. Proposed plan (needs your approval)

Smallest safe order, each step with a regression test and a measurement before any claim:

1. **Baseline first (no code change):** run `tools/benchmark.py` against the mock and, if you can provide it, a
   real Ollama, recording p50/p95/p99, requests per second, CPU/RSS, Postgres and Redis connection counts. Gateway
   overhead is measured against the mock model (fixed latency); real inference latency is reported separately.
2. **Security fixes S1, S2, S3, S4** (highest user-safety value, low risk).
3. **P1** shared Redis connections; re-measure the connection count and latency.
4. **P2 and P3** upstream semaphore and backpressure, lock released on cancellation.
5. **P10** structured logs and Prometheus metrics (also needed to prove the rest).
6. **P4, P7, P9** database writer, pool settings, key-lookup cache.
7. **P5, P6, P8** semantic lookup and serialization, only if the baseline shows they matter.
8. Production readiness: `cargo audit`, image scan, `EXPOSE_DEBUG_HEADERS`, docs, and `OPTIMIZATION_REPORT.md`
   with real before/after numbers.

What I need from you: approve all, or tell me which steps to skip. If you have a real Ollama host (or a GPU box)
I can benchmark against, say so; otherwise numbers will come from the mock model and will say so.
