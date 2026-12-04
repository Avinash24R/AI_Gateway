# Deployment test report

Every deployment file was tested as far as the build environment allowed. This report says **how** each
one was tested, **what was found**, **what was changed**, and **what could not be tested**.

**Environment limits that mattered:** a Docker daemon could be started, but Docker Hub and other container
registries were blocked by the sandbox's network policy, so no base image (`rust`, `debian`, `postgres`, `redis`,
`caddy`, `ollama`) could be pulled and no container could be started. Go's module proxy was blocked too. I did not try to work
around either block. Instead I ran the same software natively (the real release binary, real Caddy 2.6.2, real
Postgres 16 and Redis 7 with the compose files' own flags).

## Summary of problems found and fixed

| # | Where | Problem found | Change made |
|---|---|---|---|
| 1 | `src/config/settings.rs`, `deploy/.env.prod.example` | The example secret `change-me-long-random` is 20 characters, so it **passed** the "at least 16 characters" check. Someone who forgot to edit `.env` would have gone public with a guessable key | Any secret containing `change-me`, `changeme` or `replace-with` is refused. Unit test added. Verified with the real binary |
| 2 | `src/main.rs` | The service connected to the database **before** validating keys, so a weak key was only reported after (or masked by) a database error | Settings are validated first thing in `main`, so a bad key fails immediately and clearly |
| 3 | `deploy/Caddyfile` | Caddy's `request_body { max_size }` turned an oversized request into **502 Bad Gateway** instead of a clean error | Removed it. The gateway already enforces 256 KB and returns a proper `413` JSON error, and that now reaches the client through Caddy |
| 4 | `Dockerfile` | `# syntax=docker/dockerfile:1` makes every build download an extra frontend image from Docker Hub (it failed here) and adds nothing | Removed |
| 5 | `Dockerfile` | The binary needs `libssl3` at runtime, but the runtime image only got it indirectly as a dependency of `curl` | `libssl3` is now installed explicitly |
| 6 | `.dockerignore` | Build context included docs, tools, deploy files and docs that the image never uses | Excluded (smaller, faster builds) |

Also added: `deploy/smoke-test.sh` (post-deploy checker, itself tested in both a healthy and a broken setup),
a troubleshooting table and a verified/unverified section in `DEPLOY.md`.

## File by file

### `docker-compose.yml` (development)
* **Test:** `docker compose config` validates and interpolates.
* **Result:** valid. Unchanged apart from passing the new variables with safe dev defaults.
* **Not tested:** starting the containers. Note it still joins an external network `ai_agent_default` from your original setup; `docker compose up` fails if that network doesn't exist.

### `deploy/docker-compose.prod.yml`
* **Tests:**
  * `docker compose config` with no `.env` → fails loudly and names each missing secret (`DOMAIN`, `POSTGRES_PASSWORD`, `GATEWAY_API_KEYS`). Good.
  * With the example env → resolves; memory limits convert correctly.
  * The gateway's environment was extracted from the resolved compose file (all 16 variables) and used to start the **real release binary** against an **empty** database. It parsed every value (including `RATE_LIMIT_REFILL_PER_SECOND=0.5`, an empty `GATEWAY_ADMIN_KEY` handled where set), ran both migrations and served requests.
  * Postgres 16 started with the compose flags (`shared_buffers=48MB`, `max_connections=30`, `work_mem=2MB`) and reported them. Redis started with `--maxmemory 64mb --maxmemory-policy volatile-lru --appendonly no --save ""` and reported them.
  * Gateway memory: about 18 MB idle and 22 MB after 600 requests at concurrency 16, against the 192 MB limit.
* **Not tested:** container networking and service-name DNS, `depends_on` health ordering, the `mem_limit` enforcement, and the Ollama service. They are standard Compose features, but I never ran them.

### `deploy/Caddyfile`
* **Tests:** `caddy validate` → "Valid configuration". Then real Caddy in front of the real gateway (HTTP-only address so no certificate was needed): `/health` 200; chat through the proxy with all `x-gateway-*` headers; second identical call a cache hit; missing/wrong key 401; `/v1/admin/usage` returns **404 through the proxy even with the correct admin key**, while a direct loopback call with the admin key returns 200 and a client key returns 401; gzip applied; `Server` header removed; HSTS and `nosniff` present; batch submitted and completed through the proxy; oversized body → clean 413 (after fix 3); rate limit: 45 rapid requests gave 29 × 200 and 16 × 429 with `Retry-After`.
* **Tested with Caddy 2.6.2** (from apt). The Docker image uses a newer 2.x; every directive used exists in both.
* **Not tested:** automatic HTTPS (Let's Encrypt issuance) because it needs a public DNS name and open ports.

### `Dockerfile`
* **Tests:**
  * Parsed by BuildKit (`docker build --check`); it stopped only at the blocked base-image lookup.
  * The build steps were replayed natively in a clean directory with only the files the Dockerfile copies: dependency layer with a dummy `main`, delete stubs, copy real sources, build. Source files were deliberately given **old timestamps** to reproduce the classic trap where the stub binary gets shipped. Result: the real 9 MB binary was produced (it ran the real startup code).
  * `ldd` showed the shared libraries it needs (`libssl3`, `libcrypto3`, libc), which led to fix 5.
  * The `HEALTHCHECK` command (`curl -fsS http://127.0.0.1:3421/health`) succeeds against the running gateway.
  * `SIGTERM` (what `docker stop` sends) → logs "shutdown signal received", exits in about 2 seconds.
* **Not tested:** the actual `docker build` (no base image), the `apt-get install` line inside Debian bookworm, the non-root user at runtime.

### `.github/workflows/ci.yml` and `docker.yml`
* **Tests:** `actionlint` 1.7.12 (no findings); GitHub's workflow JSON schema (valid); `yamllint`.
* **CI replay:** `cargo test --locked` with only `DATABASE_URL`/`TEST_DATABASE_URL` set, no `.env`, a freshly created **empty** database and default test parallelism, three times in a row → 97 passed each time. That also proves `Cargo.lock` is in sync and the parallel migrations don't race.
* **Not tested:** the workflows on GitHub itself: action versions resolving, GHCR push permissions, the arm64 build under emulation (slow on the first run), cache behaviour.

### `.env.example` and `deploy/.env.prod.example`
* The example production secrets are refused by the gateway (fix 1), weak and short keys are refused, and strong keys pass the check (verified with the real binary for each case).

### `deploy/smoke-test.sh`
* **Tests:** syntax check; run against the real stack with the model server **down** (5 pass, 1 fail with a useful hint, exit 1), with the gateway **down** (failures with hints, exit 1), and fully healthy (8/8, exit 0).

### `DEPLOY.md` (Oracle steps)
* **Cannot be tested here:** it needs an Oracle account and a VM. The Docker, swap and Compose commands follow standard documented procedures and the configuration they point at is tested above. The iptables rule positions are the least certain part: on a fresh Oracle Ubuntu image, run `sudo iptables -L INPUT -n --line-numbers` first and insert **before** the final `REJECT` rule if line 6 is wrong.
* Facts about Oracle's free-tier limits come from the sources listed in the guide and have changed before; check your console.

## Re-test with the TIRAC safe-caching option (`CACHE_POLICY=tirac`)

| Check | Result |
|---|---|
| `docker compose config` with tirac env, and with no policy vars (defaults to `basic`) | valid; variables reach the gateway service |
| Start-up refusal: missing secret, placeholder secret, `CACHE_POLICY=bogus`, tirac with `CACHE_ENABLED=false` | all refused with a clear message |
| Real release binary with the exact compose environment, behind real Caddy using `deploy/Caddyfile` | `deploy/smoke-test.sh`: 8 passed, 0 failed |
| Live through Caddy: miss then exact hit; other tenant misses the same question; scope header misses; sensitive prompt never cached (`non_cacheable`); `POST /v1/cache/invalidate` clears only that tenant; `tenant_id` in body gives 400; bad key gives 401 | as expected |
| Redis inspection | cache and namespace keys are HMAC hashes; tenant ids appear only in the older `rate_limit:` and `budget:` keys |
| CI replay (no `.env`, `--locked`, 3 runs) | 113 tests passed each time |

Found while testing: leftover queued rows in `batch_jobs` from interrupted runs make batch tests flaky on a *reused* database (the e2e worker claims them). CI uses a fresh database, so it is unaffected; truncate `batch_jobs` when reusing a local one.

Still untested here: image pulls, arm64 build, real certificates, Oracle console steps, and container networking (see above).

## Re-test after the security-hardening round

| Check | Result |
|---|---|
| `docker compose config` for prod: without `CACHE_KEY_HMAC_SECRET` | refuses ("required variable ... is missing"); with it: valid, `APP_ENV=production`, `CACHE_POLICY=tirac` |
| Gateway start-up refusals (real binary, compose env): production with no `CACHE_POLICY`; production + `basic`; `PENDING_LOCK_TTL_SECONDS=30` | all refused with a clear message |
| Real binary behind real Caddy: `deploy/smoke-test.sh` | 8 passed, 0 failed |
| `/v1/admin/keys` through Caddy | 404 (admin API not public) |
| On loopback: create a database key, use it (miss then exact hit), revoke it, use it again | 201 -> 200 -> 200 -> revoked -> 401; table holds only the hash |
| CI replay (no `.env`, `--locked`, empty batch table), 3 runs | 130 tests passed each time |

Found and fixed while testing: the database pool now has a 5 s acquire timeout so a database outage returns 503
quickly instead of hanging 30 s. Not verifiable here: image pulls, arm64 build, certificates, Oracle steps.

## What to do on your first real deployment

1. Push, wait for the **Publish image** workflow to finish, make the package public.
2. Follow `DEPLOY.md`, then run `deploy/smoke-test.sh`. Every failure prints what to check.
3. If something fails that isn't covered in the troubleshooting table, the most likely places are the ones listed above as "not tested".
