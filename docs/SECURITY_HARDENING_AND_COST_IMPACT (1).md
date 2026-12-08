# Security hardening of the cache: what changed, why it helps, and what it does to cost

This round responds to a design review of the TIRAC safe-caching policy. Every change below is in the code and
covered by automated tests (157 passing, run three times on an empty database with no `.env`, as CI does).

## 1. What was wrong or weak, and what we did

| Review point | Status | What we did |
|---|---|---|
| **No authenticated tenant identity** | Partly already true; now complete | The tenant was already derived from a verified API key (a `tenant_id` in the body is rejected with 400, and the key sets the identity used for rate limits, budgets, usage and cache keys). What was missing: **hashed, revocable keys**, and a **trusted scope**. Added tables `tenants` / `api_keys` (SHA-256 hash only, shown once), admin endpoints to create and revoke keys, per-key authorization scope, and scope in every cache key. |
| Caller-supplied `x-cache-scope` was trusted | Fixed | The scope of the *verified key* is always part of the key. The header can only split a tenant's cache further, never merge or widen it. |
| TIRAC defaulted to `basic` | Fixed for production | `APP_ENV=production` refuses to start unless `CACHE_POLICY` is set; `basic` in production needs `ALLOW_BASIC_CACHE_IN_PRODUCTION=true`. The production compose file defaults to `tirac` and refuses to start without `CACHE_KEY_HMAC_SECRET`. TIRAC initialisation errors stop the process; there is no silent fallback. |
| Old unscoped semantic key still reachable | Fixed | Renamed to `legacy_` semantics and restricted to the basic arm of one planning function; the old `lookup`/`store` helpers are test-only. TIRAC calls only the policy-keyed, namespaced, threshold/TTL-aware methods. |
| Keyword classifier is not a security boundary | Hardened (honest limit below) | Whole-word matching (no more `otp` inside `footpath`); far wider sensitive list (transactions, payments, spending, "yesterday", "last week"...); **first-person questions ("my router") become exact-only**; **numbers of 4+ digits become exact-only**; requests may tighten with `x-cache-mode: exact_only` or `bypass` but can never loosen. |
| Embeddings not validated | Fixed | Every store and lookup rejects empty, non-finite, wrong-sized (`EMBEDDING_DIMENSIONS`) or non-normalised vectors; mismatched sizes never match; the **embedding model name is part of the key**. |
| Corrupt Redis JSON caused an error | Fixed | A corrupt entry is logged, deleted and treated as a miss. |
| Redis / auth failure behaviour | Made explicit | Redis down -> cache bypassed, inference continues. Cache write fails -> answer still returned. Corrupt entry -> miss. **Database (key store) down -> 503, never a bypass.** |
| Redis lock TTL vs inference time | Fixed | Startup refuses `PENDING_LOCK_TTL_SECONDS` below 125 s (60 s deadline, one escalation, slack) so a second identical request cannot start a duplicate paid inference. |
| Constructors panicked on bad config | Fixed | `RedisCache::try_new` returns errors; invalid values stop startup with a message, not a panic. |
| Batch jobs ignored scope | Fixed | The verified key's scope is stored with each batch item (`batch_jobs.scope`). |

## 2. How it helps users

* **A customer can never be served another customer's answer.** Keys are HMAC hashes over the verified tenant, a
  namespace version, the key's scope, the model and the whole conversation. Guessing or forging a key without the
  secret is not possible, and tenants do not appear in cache keys.
* **Different permission levels do not leak into each other.** Two keys of one tenant with different scopes get
  separate caches.
* **Personal or time-dependent questions are always answered fresh** ("show my last transaction", "how much did I
  spend yesterday"). Questions about "my" things or specific ids are only reused on an exact repeat.
* **Lost key? Revoke it in one call**, effective immediately; the database never holds a usable key.
* **Bad data cannot take the service down**: corrupt cache entries and Redis outages degrade to "no cache", not errors.

## 3. How it helps cost cutting

Caching is the biggest lever on inference cost, but only a *safe* cache can be left switched on for real customers.
An unsafe cache has to be disabled the first time it leaks, and then the savings are zero.

* **Savings stay on.** General, impersonal FAQ-style traffic (the bulk of repeated enterprise questions) is still
  served from the exact cache and the semantic cache, so those requests cost no model tokens.
* **The restrictions are narrow.** Only sensitive requests skip the cache entirely, and only first-person or
  id-bearing requests lose *fuzzy* matching; their exact repeats are still free.
* **Duplicate spend is prevented.** The in-flight lock now outlives the longest inference, so identical concurrent
  requests share one model call instead of paying twice.
* **Pricing-type questions use a stricter threshold and short TTL**, avoiding costly wrong answers that cause
  re-asks and support work.
* **Invalidation is one call per tenant**, so a customer can refresh stale knowledge without anyone disabling the
  whole cache.
* **Measurable.** Each request records `cache_eligibility` in Postgres, and `/v1/usage` reports tokens avoided and
  money saved, so the share of traffic that is cacheable can be reported rather than guessed.

Trade-off, stated plainly: the conservative rules reduce the hit rate compared with the unrestricted `basic`
policy. Review `cache_eligibility` counts after a week of real traffic and widen term lists only where you can
justify it.

## 4. New and changed settings

| Variable | Default | Meaning |
|---|---|---|
| `APP_ENV` | `development` (`production` in the prod compose file) | `production` makes `CACHE_POLICY` mandatory |
| `CACHE_POLICY` | `basic` (`tirac` in prod compose) | `basic` or `tirac` |
| `ALLOW_BASIC_CACHE_IN_PRODUCTION` | `false` | Explicit opt-in to run `basic` in production |
| `CACHE_KEY_HMAC_SECRET` | none | Required for `tirac`, 16+ chars, not a placeholder |
| `TIRAC_NON_CACHEABLE_TERMS`, `TIRAC_EXACT_ONLY_TERMS`, `TIRAC_PERSONAL_TERMS`, `TIRAC_PRODUCT_TERMS` | built-in lists | Comma-separated overrides |
| `TIRAC_PRODUCT_THRESHOLD`, `TIRAC_PRODUCT_TTL_SECONDS` | `0.97`, `900` | Stricter match and shorter life for pricing-type questions |
| `EMBEDDING_DIMENSIONS` | unset | Pins the vector size (all-minilm = 384) |
| `PENDING_LOCK_TTL_SECONDS` | `180` | Must be at least 125 |
| `GATEWAY_API_KEYS` | none | Now `client:key[:scope]` |

Request headers: `x-cache-scope` (extra partition), `x-context-version` (knowledge revision),
`x-cache-mode` (`exact_only` or `bypass`; `public_shared` is rejected on purpose).
Endpoints: `POST /v1/cache/invalidate`, `POST /v1/admin/keys`, `POST /v1/admin/keys/{id}/revoke`.
Response header: `x-gateway-cache-eligibility`. Migrations: `20261202000000_cache_eligibility.sql`,
`20261203000000_tenants_and_api_keys.sql`.

## 5. What is tested

Redis and Postgres integration tests (no mocks of the cache): A stores then hits; B misses on identical and
similar questions; namespace change hides old answers; different trusted scope shares nothing (env and database
keys); non-cacheable requests are neither read nor written (a poisoned slot is ignored and left untouched);
exact-only skips semantic; `x-cache-mode` can only tighten; Redis unavailable -> inference continues; corrupt
exact and semantic entries -> miss; invalid vectors rejected; lock-TTL and production-policy refusals; keys stored
only as hashes; revoked key -> 401 on the next request; key store down -> 503; tenant name cannot clash with a
configured client; admin endpoints need the admin key and are 404 through Caddy.

## 6. Honest limitations and next steps

* **The classifier is still heuristic.** It is now conservative, but it can miss phrasings. The review's best
  advice remains to classify by *endpoint or data source* too: put private/dynamic traffic behind
  `x-cache-mode: bypass` (or give those clients their own scope). Next step: a small classifier model.
* **`public_shared` mode is not implemented.** Sharing answers across tenants is where leaks come from; every
  cache here is per tenant. Next step: an allow-listed set of explicitly public documents.
* **Failed-login rate limiting is not in the gateway.** Keys are 256-bit random (`gw_` + 64 hex), so guessing is
  impractical, and unknown tokens without the `gw_` prefix never touch the database; still, add Caddy rate limiting
  or fail2ban in front for defence in depth.
* **One database lookup per request for `gw_` keys.** It is an indexed query; add a short Redis cache of key
  records if profiling shows it matters (revocation would then lag by that TTL).
* **Redis + HMAC instead of pgvector + row-level security.** Isolation is enforced by key construction in
  application code, with no second layer in the database.
* **Adaptive thresholds are not implemented**; thresholds are fixed per category.
* **Not tested here:** real Docker image pulls, arm64 build, real certificates, Oracle console steps.
