# AI Gateway: what we built, what it can't do yet, and how to fix that

*Written alongside the code so it can be read, shared with an interviewer, and kept honest.*

---

## 1. Starting point and goal

**Before:** a solid Rust (Axum) gateway in front of Ollama with a single API key, a Redis token-bucket rate
limiter, an exact-match response cache with single-flight locking, retries/timeouts to the upstream, and request
metadata in Postgres (43 tests).

**Goal:** make it demonstrate the thing a company selling enterprise generative-AI systems cares about,
**lower inference cost without lowering quality**: avoid unnecessary model calls, use the cheapest model that
is good enough, cap runaway spend, and keep bulk work off the interactive path.

## 2. What we implemented

Request pipeline (cheapest step first, so most traffic never reaches a model):

```
auth → rate limit → ① route model → ② exact cache → ③ semantic cache → ④ token budget
     → ⑤ single-flight lock → ⑥ model call (escalate small→large if missing)
     → ⑦ store caches, record budget, persist cost row
```

| # | Feature | How it works | Cost lever |
|---|---|---|---|
| 1 | **Shared pipeline** (`services/completion.rs`) | The 300-line HTTP handler was refactored into one function used by both the live API and the batch worker, so every path gets every optimization | enabler |
| 2 | **Model router** (`router/`) | `"model":"auto"` scores the prompt: length, conversation length, requested output size, code, reasoning keywords (one keyword is a mild hint, several mean a multi-part task). Score ≥ threshold → large model, else small. Explicit model names pass through. If the small model doesn't exist upstream, it escalates to the large one | model selection |
| 3 | **Semantic cache** (`cache/semantic.rs`) | Embeds the last user message, finds the closest stored answer by cosine similarity. Safety rules: same client, same resolved model/parameters, **identical system prompt and history**, similarity ≥ threshold (0.92 default), and **identical numbers/IDs** (see §4, finding 1). Bounded per group, expires, fails open if embeddings are down | caching |
| 4 | **Token budgets** (`budget/`) | Per-client daily token counter in Redis (UTC day). Checked before a model call, recorded after. Cache hits cost nothing and still work when the budget is exhausted. Returns `429 budget_exceeded` with `Retry-After` | rate limiting / spend cap |
| 5 | **Async batch lane** (`batch/`) | `POST /v1/batches` queues up to 50 prompts in Postgres; background workers claim rows with `FOR UPDATE SKIP LOCKED` (no double processing, crash recovery after 10 min, 3 attempts with backoff). Concurrency is fixed by `BATCH_WORKERS`, so bulk work can't starve interactive traffic | asynchronous processing |
| 6 | **Cost accounting** (`cost/`, `usage/`) | Every request stores model, route, cache layer, tokens, cost, and the cost it *would* have had on a baseline model. `GET /v1/usage` reports cost, savings %, cache hit rate, tokens avoided, per-model/route split, budget left; an admin report covers all clients | proof |
| 7 | **Multi-client auth** | `GATEWAY_API_KEYS=acme:key,beta:key`; constant-time comparison across all keys; client id isolates caches, budgets, usage and batches. Weak or placeholder keys make the service refuse to start | safety for a public deploy |
| 8 | **Bug fix: `max_tokens` / `temperature` were dropped** | They were validated and used in the cache key but never sent to the model, so callers' output caps didn't cap anything. Now forwarded (`options.num_predict`) | fewer wasted output tokens |
| 9 | **Response headers** | `x-gateway-cache`, `-model`, `-route`, `-route-reason`, `-cost-usd`, `-saved-usd`, `-similarity` make every decision visible | explainability |
| 10 | **Tooling** | `tools/mock_ollama.py` (fake model server), `tools/benchmark.py` (seeded workload, A/B method) | reproducibility |
| 11 | **Deployment assets** | Multi-stage non-root Dockerfile, `deploy/docker-compose.prod.yml` (memory-capped Postgres/Redis/gateway, Caddy HTTPS, optional Ollama), GitHub Actions for tests and a multi-arch (amd64 + arm64) image, `DEPLOY.md` | shipping |
| 13 | **Safe caching policy, TIRAC** (`cache/policy.rs`, `CACHE_POLICY=tirac`) | Classifies each request *before* touching a cache: **non-cacheable** (personal/time-sensitive terms, e.g. "my account balance": never read or stored), **exact-only** (code: repeats hit, fuzzy matches don't), **cacheable** (general, or *product* with a stricter similarity floor and shorter TTL). Keys are HMAC-SHA256 over tenant (from the API key only), a per-tenant **namespace version**, optional `x-cache-scope` and `x-context-version`, model, parameters and full history, so keys can't be forged or probed, and `POST /v1/cache/invalidate` orphans one tenant's cache in O(1). Fails closed: if the namespace store is down, nothing is cached. The decision is returned in `x-gateway-cache-eligibility` and stored in `chat_requests.cache_eligibility` | safety of caching |
| 12 | **Graceful shutdown, env-configurable limits** | SIGTERM drains connections; rate-limit capacity/refill are env vars (they were hard-coded) | operability |

### Redis single-flight outcome sharing

Exact-cache misses for the same cache key now coordinate through a Redis pending lock and an ownership token. The first request that acquires the lock is the leader; concurrent requests follow that flight instead of immediately issuing another model call. A follower can receive one of four states through `Flight<T, O>`:

* `Value(T)`: the leader populated the normal response cache, so the follower serves that cached response.
* `Outcome(O)`: the leader failed and published a short-lived, serialized failure outcome. The completion pipeline maps it back to the corresponding `AppErrorKind`, preserving retry delays where applicable.
* `Lead(String)`: the pending lock no longer exists and this request atomically acquired a new ownership token, so it takes over the model call.
* `TimedOut`: no cached result or outcome arrived before the follow deadline; the request returns the existing cache-processing timeout.

`publish_outcome` verifies the lock's ownership token in a Redis script before publishing. The outcome is stored under a token-specific key for 10 seconds, and the pending lock is shortened to the same TTL. This gives followers a window to observe the failure; once it expires, a later follower may become leader. If the original request is cancelled before publishing, its lock guard releases the lock so another request can take over. Redis errors remain fail-open in the completion path, which continues without single-flight coordination. The old value-only `wait_for_json` helper is retained for tests only.

## 3. How it was verified

* **157 automated tests** (43 original + 114 new, including adversarial TIRAC isolation tests: cross-tenant identical and similar misses, scope / context-version / model / namespace changes, sensitive and code requests, stricter product threshold, fail-closed, spoofed `tenant_id` rejected, revoked key 401), stable over repeated parallel runs, passing with no `.env`
  (as CI would run them). They use a real Postgres and Redis.
* **End-to-end tests with a fake model server** that records which model was called. They prove: simple
  prompts go to the small model and hard ones to the large; escalation when the small model is missing;
  a repeat is served from cache with **zero** model calls; six concurrent identical requests produce **one**
  model call; paraphrases hit the semantic cache while different clients, different system prompts and
  different ticket numbers do not; the semantic cache fails open when embeddings are down; a budget blocks
  model calls but not cache hits; batch items are processed by the worker; two workers never claim the same
  job; API key / admin-key / per-client scoping behave.
* **Benchmark** on the real release binary (against the mock model server, 300 requests, concurrency 4):

| | Baseline (all large, no cache) | Gateway (`auto` + exact cache) |
|---|---|---|
| Model calls | 300 | 146 |
| Cache hit rate | 0% | 51% |
| p50 latency | 621 ms | 12 ms |
| Notional cost | $0.0246 | $0.0047 (−69.6% vs always-large) |

* **Footprint:** release binary 9 MB; about 18 MB resident when idle and about 22 MB after 600 requests at
  concurrency 16 (x86, measured here), far below the 192 MB container limit set for the small VM.

**Deployment files were tested afterwards** (see `docs/DEPLOYMENT_TEST_REPORT.md`): that pass found and fixed six
problems. Still unverified without your accounts: pulling the published image, the arm64 build, certificate issuance,
Oracle's console/firewall steps, and Ollama model downloads.

## 4. Things the testing taught us (worth telling in an interview)

1. **The first benchmark overstated savings.** It showed a 96.6% saving with 118 semantic hits, but only about 60
   requests were genuine paraphrases. The rest were "status of ticket 1234" vs "ticket 5678", which embeddings
   treat as almost identical. In production that returns *another customer's answer*. Fix: a guard that
   requires every number/ID in the question to match exactly, plus a test that fails without it. The corrected
   run showed 69.6%.
2. **Mock results can't validate the semantic cache.** The mock embeds by word overlap, so real paraphrases
   score low and the semantic layer contributed ~0 hits in the benchmark. The mechanics are tested; the
   benefit is unmeasured until it runs with a real embedding model.
3. **`max_tokens` was silently ignored** end to end (see #8 above).

## 5. Limitations (honest list)

**TIRAC (safe caching) specifically**
* The design document sketches pgvector + Postgres row-level security. This implementation keeps Redis and
  isolates tenants with HMAC-keyed group keys and a namespace counter instead. It is simpler to run on a 1 GB VM,
  but isolation is enforced by key construction in application code, not by the database, so a bug in that code
  would not be caught by a second layer. *Fix:* move entries to pgvector with RLS if you need defence in depth.
* Eligibility is keyword-based and deterministic. It will miss sensitive requests phrased in ways the lists do
  not cover and will over-block harmless ones. Review `TIRAC_*_TERMS` per customer. *Fix:* add a small
  classifier model and log false positives/negatives from `cache_eligibility`.
* Thresholds are static per category (general = `SEMANTIC_CACHE_THRESHOLD`, product = `TIRAC_PRODUCT_THRESHOLD`);
  the design's *adaptive* thresholds (tuning from feedback) are not implemented. *Fix:* log hits with user
  feedback and tune per category offline.
* Invalidation is per tenant, not per document; callers must send `x-context-version` to separate knowledge
  revisions. Orphaned entries are removed by TTL, not immediately.
* `x-cache-scope` is caller-supplied but can only split a tenant's cache further; the authorization scope that
  protects data is the one attached to the verified API key (see `docs/SECURITY_HARDENING_AND_COST_IMPACT.md`).

**Evidence and measurement**
* All savings figures use **notional prices** (defaults are illustrative) and a **mock** model. They show
  the gateway's mechanics, not real dollars or real answer quality.
* The workload draws from only 10 FAQs, so the cache hit rate is optimistic for real traffic.
* "Savings" assume the baseline model would have produced an equally good answer, and use the *served* model's
  token counts as the baseline's, which understates cost when the large model is more verbose.
* Embedding calls and Redis/Postgres overhead are not counted as cost.
* No quality evaluation exists: nothing checks that routed or cached answers are as good as the large model's.

**Routing**
* Heuristics, not learning. English-only keywords; short but hard prompts ("prove P≠NP") look easy; long but
  trivial prompts look hard.
* Escalation happens only when a model is *missing*, not when the small model's answer is poor (Ollama gives
  no confidence signal here).

**Caching**
* Exact cache: stale answers until TTL; no invalidation API; at temperature > 0 repeated requests return the
  *same* answer (variety is lost).
* Semantic cache: the identifier guard only covers tokens with digits. Names ("Alice" vs "Bob"), negation
  ("can I cancel" vs "can't I cancel"), and short prompts (< 8 chars, skipped) are not protected; lookup scans up
  to 200 entries per context (fine at this size, not at millions); every exact miss pays an embedding call;
  reuse is low when the system prompt or history varies; the threshold (0.92) is a guess until tuned on real data.
* Cached responses sit unencrypted in Redis; they may contain personal data.

**Budgets and rate limits**
* Budgets are a *soft* cap (concurrent in-flight requests can overshoot) in tokens, not money, one global limit for
  all clients, UTC day only, and a Redis outage means the budget check fails open.
* Rate limiting is per client, not per IP; as written it depends on Redis being up.

**Batch lane**
* Polling every second, 50 items max, no priorities, cancellation, webhooks, or cleanup (the table grows).
* For a self-hosted model, batching buys *capacity smoothing*, not a per-token discount. Hosted providers' batch
  APIs (which do discount) aren't integrated.

**Platform**
* Only the Ollama API is supported (no OpenAI/Anthropic/vLLM providers, no embeddings from other providers).
* `stream: true` is accepted but the reply still comes back in one piece and is not cached.
* Observability is `eprintln!` logs plus the usage endpoint; no tracing, Prometheus metrics, or alerts. The usage
  endpoint aggregates the raw table on every call (no rollups).
* API keys live in environment variables; rotating one needs a restart; no per-key scopes or expiry.

**Deployment**
* Single VM, no high availability; Redis has no persistence, so a restart clears caches, rate-limit state
  and daily budgets.
* Oracle's free tier has shrunk before (Arm allowance cut to 2 OCPU / 12 GB in 2026) and instances can be
  reclaimed; model speed on 2 Arm cores is modest. Don't promise uptime.
* Tests need a live Postgres and Redis and share one test database.

## 6. How to overcome them (prioritised)

| Priority | Problem | What to do | Effort |
|---|---|---|---|
| **1** | Numbers are mock-based | On the Oracle A1 box with real Ollama (`qwen2.5` or `llama3.2` small/large + `all-minilm`), run `tools/benchmark.py` in both modes and put *those* numbers in the README. Replace the notional prices with your real model/GPU cost per 1M tokens | ½ day |
| **2** | Semantic threshold unproven | Build a labelled set of ~200 question pairs (same / different intent). Sweep the threshold, plot false-hit rate vs hit rate, choose the point with ~0% false hits. Add it as `tools/eval_semantic.py` | 1 day |
| **3** | No quality check on routing/caching | Add an eval gate: run N prompts through the large model and through the routed path, score with exact-match or an LLM judge, fail the build if quality drops more than X%. This is the single most "enterprise" addition | 2 days |
| **4** | Router is a heuristic | Log router features + whether users thumbs-down; train a tiny classifier; add confidence escalation (ask small model to self-rate, or compare against a cheap verifier) and a per-client override | 2-3 days |
| **5** | Observability | Replace `eprintln!` with `tracing`; add a `/metrics` Prometheus endpoint (cache hit rate, route mix, cost, queue depth); a Grafana board for the demo | 1-2 days |
| **6** | Only Ollama | Add a provider trait (Ollama, OpenAI-compatible, Anthropic) with per-provider pricing; use hosted **batch APIs** for the async lane to get real batch discounts | 2-3 days |
| **7** | Streaming | Stream SSE from upstream; cache the assembled response afterwards | 1-2 days |
| **8** | Cache safety / privacy | Per-client TTLs and an invalidation endpoint; optional encryption of cached bodies; extend the guard to named entities; skip caching when a request is flagged sensitive | 1-2 days |
| **9** | Budgets | Money-based budgets, per-client limits in the DB, hard cap via atomic reserve-then-reconcile | 1 day |
| **10** | Batch lane | `LISTEN/NOTIFY` instead of polling, priorities, cancel, result TTL + cleanup job, webhook on completion | 1-2 days |
| **11** | Deployment confidence | Run the Docker build and compose stack once; add a CI job that builds the image and runs a smoke test; second VM or managed Postgres if uptime matters | 1 day |
| **12** | Scale of semantic search | Move vectors to pgvector/Redis vector search (HNSW) when entries per context grow beyond a few hundred | 1-2 days |

## 7. What you can truthfully say about this project

* "I extended a Rust LLM gateway with model routing, a semantic cache, per-client token budgets and an async batch
  queue, and measured cost per request against an always-large-model baseline."
* "On a mock upstream the gateway cut modelled cost by about 70% and median latency from 621 ms to 12 ms. I treat that as a
  mechanism test; I have not yet measured quality or real-model numbers." *(Say the second sentence out loud; it builds trust.)*
* "My first benchmark overstated savings because the semantic cache matched queries that differed only in
  ticket numbers. I added an identifier guard and a regression test."
* "I found that `max_tokens` wasn't being forwarded to the model, so output caps weren't capping anything."
* Don't claim: production use, real dollar savings, quality parity, or uptime, until items 1-3 above are done.

## 8. Where things live

| Concern | Files |
|---|---|
| Pipeline | `src/services/completion.rs`, `src/services/ollama.rs` |
| Router / cost / budget | `src/router/`, `src/cost/`, `src/budget/` |
| Caches | `src/cache/redis.rs` (exact), `src/cache/semantic.rs`, `src/services/embeddings.rs` |
| Batch | `src/batch/`, `migrations/20261201000100_batch_jobs.sql` |
| Reports | `src/usage/`, `migrations/20261201000000_cost_tracking.sql` |
| Auth / config | `src/auth/middleware.rs`, `src/config/settings.rs` |
| End-to-end tests | `src/services/e2e_tests.rs` |
| Tooling | `tools/mock_ollama.py`, `tools/benchmark.py` |
| Deployment | `Dockerfile`, `deploy/`, `.github/workflows/`, `DEPLOY.md` |

## Ollama Cloud support

* `OLLAMA_API_KEY` (optional) is sent as `Authorization: Bearer <key>` on chat and embedding calls. It is set as a
  sensitive header, redirects are disabled so it cannot be forwarded to another host, it is never logged, returned
  or hashed into cache keys, and `Debug` output redacts it.
* Startup refuses: `https://ollama.com` without a key; a key with a non-loopback `http://` URL; URLs with embedded
  credentials; keys with spaces or control characters.
* Upstream `401/403` is logged as an operator problem and returned to callers as a generic `502`. Upstream `429` is
  returned as `503` + `Retry-After`.
* Limits: this was tested against a mock server, **not** against ollama.com (no network access to it here). Prompts
  sent to a cloud model server leave your infrastructure. Cloud concurrency limits depend on the plan; set
  `MAX_INFLIGHT_INFERENCES` to match. The semantic cache needs `/api/embed`, which a cloud key may not allow.

## Groq (OpenAI-compatible) provider

* `LLM_PROVIDER=groq|ollama` (default `ollama`, so old setups are unchanged). `LLM_BASE_URL` and `LLM_API_KEY` are the
  generic names; `GROQ_API_KEY`, `OLLAMA_BASE_URL` and `OLLAMA_API_KEY` are accepted as provider-specific fallbacks.
* For Groq the gateway posts OpenAI-style requests to `/openai/v1/chat/completions` and converts the reply to its
  internal shape, so caching, routing, budgets, batch and cost tracking are unchanged. Token counts come from the
  provider's `usage`. A reasoning model's private `reasoning` text is never forwarded to callers.
* Startup refuses: Groq without a key; a key over remote `http://`; `SEMANTIC_CACHE_ENABLED=true` on Groq (no embeddings).
* Limits: tested against a local fake Groq server, **not** against api.groq.com (no access from the build sandbox).
  Streaming is not supported (same as before). A reasoning model can spend a small `max_tokens` on hidden reasoning and
  return an empty answer with `finish_reason: "length"`; callers should leave `max_tokens` unset or generous.
  The Groq free tier is rate limited per model and its limits change; the gateway turns Groq's `429` into `503` + `Retry-After`.
