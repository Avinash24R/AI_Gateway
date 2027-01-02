# AI Gateway

A Rust (Axum) gateway that sits between applications and LLM servers (Groq or Ollama)
and **cuts inference cost**: it avoids model calls it doesn't need, sends the
easy ones to a small model, caps spend per client, and moves bulk work off the
interactive path.

```
client ─▶ auth ─▶ rate limit ─▶ ┌───────────────────────────────────────────────┐
                                │ 1 route model   (auto → small | large)        │
                                │ 2 exact cache   (Redis)                       │
                                │ 3 semantic cache(embeddings, identifier guard)│ ─▶ Groq / Ollama
                                │ 4 daily token budget                          │
                                │ 5 single-flight (collapse identical in-flight)│
                                └───────────────────────────────────────────────┘
                                         │ every request: cost + savings row ▶ Postgres
POST /v1/batches ─▶ Postgres queue ─▶ bounded background workers ─▶ same pipeline
```

## Features

| Lever | What it does | Where |
|---|---|---|
| **Exact cache** | Identical request (per client, model, params) is answered from Redis | `src/cache/redis.rs` |
| **Single flight** | N identical concurrent requests share one model call | `src/services/completion.rs` |
| **Semantic cache** | Similar questions reuse an answer. Only the last user turn is compared; the system prompt/history must match exactly; numbers/IDs must match exactly; per-client | `src/cache/semantic.rs` |
| **Safe caching policy (TIRAC)** | `CACHE_POLICY=tirac`: HMAC-keyed tenant-isolated cache keys, per-tenant invalidation (`POST /v1/cache/invalidate`), eligibility rules (cacheable / exact-only / non-cacheable), stricter threshold + shorter TTL for pricing questions, optional `x-cache-scope` and `x-context-version` headers. Production default is `tirac`; trusted per-key scopes, hashed revocable DB keys, conservative eligibility rules. See `docs/SECURITY_HARDENING_AND_COST_IMPACT.md` | `src/cache/policy.rs` |
| **Model router** | `"model": "auto"` scores prompt complexity (length, code, reasoning words, turns, requested output) and picks a small or large model; escalates if the small model is missing | `src/router/` |
| **Token budgets** | PostgreSQL-backed per-client daily reservations; atomic admission prevents concurrent overspend, durable idempotent usage events settle each reservation, and cache hits are free | `src/budget/` |
| **Rate limiting** | Redis token bucket per client | `src/rate_limit/` |
| **Async batch lane** | `POST /v1/batches` queues up to 50 prompts in Postgres; `SKIP LOCKED` workers with a fixed concurrency process them | `src/batch/` |
| **Cost accounting** | Every request stores model, route, cache layer, tokens, cost and the cost it *would* have had on the baseline model | `src/usage/`, `src/cost/` |
| **Output cap forwarded** | `max_tokens`/`temperature` now reach the model (they were previously dropped) | `src/models/chat.rs` |
| **Multi-client auth** | `GATEWAY_API_KEYS=acme:key,beta:key`, constant-time compare, weak keys refused at startup | `src/config/settings.rs` |

## API

```bash
# Chat (OpenAI-style). Use "auto" to let the router choose the model.
curl -s localhost:3421/v1/chat/completions \
  -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -d '{"model":"auto","messages":[{"role":"user","content":"Where is my order 1042?"}],"max_tokens":128}' -i
```

Response headers explain what happened:
`x-gateway-cache: miss|exact|semantic`, `x-gateway-cache-eligibility` (tirac only), `x-gateway-model`, `x-gateway-route` (`explicit|auto_small|auto_large`),
`x-gateway-route-reason`, `x-gateway-cost-usd`, `x-gateway-saved-usd`, `x-gateway-similarity`.

| Endpoint | Purpose |
|---|---|
| `POST /v1/chat/completions` | Chat completion (non-streaming upstream) |
| `POST /v1/batches` → `GET /v1/batches/{id}` | Async bulk lane |
| `GET /v1/usage?hours=24` | Your cost, savings, cache hit rate, per-model split, budget left |
| `GET /v1/admin/usage?client=` | All clients (needs `GATEWAY_ADMIN_KEY`; blocked at the public proxy) |
| `GET /health` | Liveness |

Errors: `401 unauthorized`, `429 rate_limited`, `429 budget_exceeded` (with `Retry-After`), `404 model_unavailable`,
`503 cache_processing_timeout`, `502/504` upstream problems.

## Run locally

```bash
cp .env.example .env
docker compose up -d postgres postgres_test redis      # dev databases
ollama pull llama3.2:1b && ollama pull llama3.2:3b     # and `all-minilm` for the semantic cache
cargo run
cargo test                                             # needs the two databases + Redis
```

No GPU? Use the bundled fake model server to try everything: `python3 tools/mock_ollama.py`.

## Measuring the savings

`tools/benchmark.py` replays a seeded workload (35% repeated FAQs, 20% paraphrases, 30% unique simple,
15% unique complex) and prints measured tokens, cost and latency from `/v1/usage`.

```bash
# Baseline: caches off, everything to the large model
CACHE_ENABLED=false SEMANTIC_CACHE_ENABLED=false cargo run          # in another shell
python3 tools/benchmark.py --key $KEY --model llama3.2:3b

# Optimized: caches on, router on
python3 tools/benchmark.py --key $KEY --model auto
```

Reference run against the **mock** model server (so it measures the gateway, not model quality; 300 requests, concurrency 4):

| | Baseline (all large, no cache) | Gateway (`auto` + exact cache) |
|---|---|---|
| Model calls | 300 | 146 |
| Cache hit rate | 0% | 51% |
| p50 latency | 621 ms | 12 ms |
| Notional cost | $0.0246 | $0.0047 (−69.6% vs always-large) |

Read this carefully: prices are notional (set `MODEL_PRICING`), the workload repeats a pool of 10 FAQs
so the hit rate is optimistic, the mock cannot tell you answer quality, and the semantic layer scored 0 hits
here because the mock's word-overlap embeddings can't recognise paraphrases. Re-run with real Ollama
(`all-minilm` for embeddings) before quoting any number. Details in
[`docs/IMPLEMENTATION_AND_LIMITATIONS.md`](docs/IMPLEMENTATION_AND_LIMITATIONS.md).

## Deploy

See [`DEPLOY.md`](DEPLOY.md) (Oracle Cloud free tier, HTTPS with Caddy, GitHub Actions image).

## Configuration

Every setting is an environment variable; `.env.example` lists them all with comments.
When `DAILY_TOKEN_BUDGET` is enabled, `DAILY_TOKEN_BUDGET_MAX_OUTPUT_TOKENS` (default `2048`) caps the effective `max_tokens` for budgeted requests. Prompt reservation uses UTF-8 byte length plus per-message overhead; provider-reported usage replaces the reservation at settlement. If usage is missing, the conservative reservation is charged. PostgreSQL is the source of truth for both reservations and usage events, so an accounting database error fails closed before dispatch or leaves capacity reserved after dispatch.
