# Deploying to Oracle Cloud (free tier) with HTTPS

Goal: a public URL like `https://gateway.<your-domain>/health` that anyone can reach, with chat/batch/usage
endpoints protected by API keys, HTTPS certificates handled automatically, and Postgres/Redis never exposed.

## Which model provider? (this guide's default: Groq)

The default setup uses **Groq**: the models run on Groq's servers, so the VM needs no GPU, no model downloads and
little RAM; a 1 GB micro VM is enough. Groq has a free tier (no credit card when this was written) with per-model
limits. You only need an API key.

1. Create a key at https://console.groq.com/keys.
2. Put it in `deploy/.env` as `GROQ_API_KEY=...` and keep `LLM_PROVIDER=groq` (step 6). The gateway sends it as
   `Authorization: Bearer <key>`, only over `https://`. It is never logged, never returned to callers and never put
   in a cache key. The gateway refuses to start with `LLM_PROVIDER=groq` and no key.
3. The three models set up in `.env.prod.example`: `openai/gpt-oss-20b` (small, the default), `openai/gpt-oss-120b`
   (large, for long or complex prompts) and `qwen/qwen3.8-27b` (a third model callers select by name). List what
   your key can use: `curl -H "Authorization: Bearer $GROQ_API_KEY" https://api.groq.com/openai/v1/models`.
   Model lists and free limits change; Groq announced the shutdown of `llama-3.1-8b-instant` and
   `llama-3.3-70b-versatile` for 2026-08-16, so avoid them.
4. **Free-tier limits are per model** (gpt-oss: about 30 requests/min, 1,000/day, 8,000 tokens/min and 200,000
   tokens/day when this was written; see https://console.groq.com/settings/limits). When one is hit Groq answers
   `429` and the gateway passes it on as `503` + `Retry-After`. The gateway's own rate limit
   (`RATE_LIMIT_CAPACITY`, `RATE_LIMIT_REFILL_PER_SECOND`), `DAILY_TOKEN_BUDGET`, caching and routing all help you
   stay inside them. `MAX_INFLIGHT_INFERENCES=2` keeps bursts small.
5. **No semantic cache on Groq** (it has no embeddings endpoint): keep `SEMANTIC_CACHE_ENABLED=false`; the gateway
   refuses to start otherwise. The exact cache and TIRAC safe caching work normally.

**Privacy note:** with a hosted provider, prompts leave your VM and go to Groq. Read Groq's current data terms
before sending customer data, and do not send anything you may not share with a third party. The gateway's cache,
key and retention protections apply to your side only.

Prefer to keep prompts on your own machine? Set `LLM_PROVIDER=ollama`, `LLM_BASE_URL=http://ollama:11434`, leave
the keys empty, start with `--profile with-ollama`, and follow the local-model parts below (sections 0 and 6).
The old `OLLAMA_BASE_URL` / `OLLAMA_API_KEY` names still work with `LLM_PROVIDER=ollama` (Ollama Cloud too).

## 0. Check what "free" gives you today

Oracle changed its Always Free limits in 2026, and many blog posts still show the old numbers. As of the
current Always Free documentation:

| Shape | Free allowance | Good for |
|---|---|---|
| `VM.Standard.E2.1.Micro` (AMD) | up to 2 VMs, **1 GB RAM each** | the gateway stack only (no LLM) |
| `VM.Standard.A1.Flex` (Arm/Ampere) | **2 OCPU + 12 GB total** for free-tier accounts (it used to be 4 OCPU / 24 GB; Pay-As-You-Go accounts may still get the larger amount) | gateway **and** small models |

So "2 GB" is realistic only as two 1 GB micro VMs. For running models on the box, use one **A1 Flex**
instance with 2 OCPU / 12 GB. Verify the numbers in your own console before you start, because Oracle has
been adjusting them.

The Docker image must match the CPU: A1 is **arm64**, the micro is **amd64**. The GitHub workflow builds both.

### Memory budget (limits set in `deploy/docker-compose.prod.yml`)

| Container | Limit |
|---|---|
| Caddy | 64 MB |
| Gateway | 192 MB |
| Postgres | 192 MB |
| Redis | 96 MB |
| **Stack total** | **~550 MB** |
| Ollama + models (A1 only) | whatever remains: a 0.5B model needs well under 1 GB, a 1.5B model roughly 1-2 GB, a 3B model roughly 2-3 GB (rough figures, check with `ollama ps`) |

On a 1 GB micro VM the stack fits but leaves nothing for a model. Either point `OLLAMA_BASE_URL` at another
machine (your PC, over Tailscale/WireGuard) or use the A1 instance.

## 1. Publish the image (GitHub)

```bash
git add -A && git commit -m "Cost-aware gateway: router, caches, budgets, batch lane" && git push
```

The `Publish image` workflow builds `ghcr.io/avinash24r/ai_gateway:latest` for amd64 + arm64. The first arm64
build runs under emulation and can take a long time; later builds reuse the cache.

Then on GitHub: *your profile → Packages → ai_gateway → Package settings → Change visibility → Public*,
so the server can pull without logging in. (Alternative: keep it private and run
`docker login ghcr.io` on the server with a personal access token that has `read:packages`.)

## 2. Create the VM

1. Oracle Cloud console → *Compute → Instances → Create instance*.
2. Image: **Ubuntu 24.04** (pick the aarch64/ARM build for A1).
3. Shape: *Change shape* → Ampere → `VM.Standard.A1.Flex`, **2 OCPU / 12 GB** (or the AMD micro).
   Make sure it shows the "Always Free-eligible" label. "Out of host capacity" is common: try another
   availability domain or retry later.
4. Add your SSH public key. Boot volume: the default 50 GB is fine.
5. After it starts, *Networking → Reserved public IPs* (or the VNIC's IP settings): make the public IP
   reserved so it does not change if you recreate the VM.

## 3. Open the ports (two places!)

**a) Cloud firewall:** *VCN → Subnet → Security List → Add ingress rules*:

| Source CIDR | Protocol | Port |
|---|---|---|
| `0.0.0.0/0` | TCP | 80 |
| `0.0.0.0/0` | TCP | 443 |
| `<your-ip>/32` | TCP | 22 (leave SSH restricted to you) |

**b) The VM's own firewall.** Oracle's Ubuntu images ship with iptables rules that block everything except
SSH, so the cloud rule alone is not enough:

```bash
ssh ubuntu@<public-ip>
sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 80  -j ACCEPT
sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 443 -j ACCEPT
sudo apt-get update && sudo apt-get install -y iptables-persistent   # accept saving current rules
sudo netfilter-persistent save
```

## 4. Install Docker and add swap

```bash
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker $USER && newgrp docker

# a small safety net so a memory spike doesn't kill containers
sudo fallocate -l 2G /swapfile && sudo chmod 600 /swapfile
sudo mkswap /swapfile && sudo swapon /swapfile
echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
```

## 5. Get a hostname (free)

Caddy needs a name to obtain a certificate. Pick one:

* **DuckDNS**: create `yourname.duckdns.org` and point it at the VM's public IP.
* **nip.io**: no signup, the name encodes the IP, e.g. `203-0-113-10.nip.io` for `203.0.113.10`.
* Your own domain: add an `A` record to the IP.

Wait until `ping <name>` shows the VM's IP.

## 6. Configure and start

```bash
git clone https://github.com/Avinash24R/AI_Gateway.git && cd AI_Gateway/deploy
cp .env.prod.example .env
nano .env        # set DOMAIN, POSTGRES_PASSWORD, GATEWAY_API_KEYS, GATEWAY_ADMIN_KEY,
                 # CACHE_KEY_HMAC_SECRET, GROQ_API_KEY, models
./check-env.sh   # pre-flight: tells you exactly what is wrong before you start anything
```

**Safe caching (TIRAC) is on by default in production.** `deploy/docker-compose.prod.yml` sets
`APP_ENV=production` and `CACHE_POLICY=tirac`, and it will not even start until `CACHE_KEY_HMAC_SECRET` is set:

```bash
echo "CACHE_KEY_HMAC_SECRET=$(openssl rand -hex 32)" >> .env     # or paste it with nano
echo "REDIS_PASSWORD=$(openssl rand -hex 24)" >> .env              # Redis now requires a password
```

Guard rails you can rely on (each one stops the gateway at start-up with a message in
`docker compose logs gateway`, instead of silently running a weaker setup):

* `APP_ENV=production` with `CACHE_POLICY` unset -> refused. `CACHE_POLICY=basic` in production -> refused unless
  you also set `ALLOW_BASIC_CACHE_IN_PRODUCTION=true`.
* Missing, short or placeholder `CACHE_KEY_HMAC_SECRET` -> refused. `tirac` needs `CACHE_ENABLED=true` (set in the compose file).
* `PENDING_LOCK_TTL_SECONDS` below 125 -> refused (the in-flight lock must outlive the longest inference).
* Redis has no password or a weak one in `REDIS_URL` -> refused (compose also refuses to start without `REDIS_PASSWORD`).
  Only for a private, trusted network can you set `ALLOW_UNAUTHENTICATED_REDIS=true`.
* Keep `CACHE_KEY_HMAC_SECRET` stable. Changing it is a safe way to empty every cache at once, but do not rotate it casually.

After deploying, a chat response carries `x-gateway-cache-eligibility`, and `POST /v1/cache/invalidate`
(with the client's key) empties that one client's cache.

Generate every secret with `openssl rand -hex 32`. The gateway **refuses to start** with a key that is shorter
than 16 characters or contains `change-me` / `replace-with`, so the example values cannot go live by accident
(`docker compose logs gateway` shows the reason). `.env` is git-ignored; never commit it.

```bash
# Groq (default): nothing to download
docker compose -f docker-compose.prod.yml up -d
docker compose -f docker-compose.prod.yml logs gateway | grep "model server"   # expect: model server (groq): https://api.groq.com | api_key=set

# --- Only if you self-host models instead (LLM_PROVIDER=ollama, LLM_BASE_URL=http://ollama:11434, keys empty) ---
docker compose -f docker-compose.prod.yml --profile with-ollama up -d
docker compose -f docker-compose.prod.yml exec ollama ollama pull qwen2.5:0.5b
docker compose -f docker-compose.prod.yml exec ollama ollama pull qwen2.5:1.5b
# and set ROUTER_SMALL_MODEL / ROUTER_LARGE_MODEL / MODEL_PRICING to those names

# Semantic cache is off by default. It needs an embedding model (Ollama only; Groq has none). With Ollama Cloud only enable it after
# confirming your key can call /api/embed (it may not), otherwise leave SEMANTIC_CACHE_ENABLED=false.
```

## 7. Verify

Fastest way: run the bundled smoke test. It checks health, that keys are required, a real chat call, the
cache, the usage endpoint, that the admin report is **not** public, and the TLS certificate, and prints a
hint for each failure:

```bash
./smoke-test.sh https://<your-hostname> <a-key-from-GATEWAY_API_KEYS>
```

Or by hand:

```bash
curl https://<your-hostname>/health

curl -s https://<your-hostname>/v1/chat/completions \
  -H "Authorization: Bearer <a-key-from-GATEWAY_API_KEYS>" -H "Content-Type: application/json" \
  -d '{"model":"auto","messages":[{"role":"user","content":"Say hello in five words"}],"max_tokens":32}' -i
# run it twice: the second response has  x-gateway-cache: exact

curl -s https://<your-hostname>/v1/usage -H "Authorization: Bearer <key>"
```

The operator report is blocked on the public hostname on purpose. Reach it through an SSH tunnel:

```bash
ssh -L 3421:127.0.0.1:3421 ubuntu@<public-ip>
curl -s localhost:3421/v1/admin/usage -H "Authorization: Bearer <GATEWAY_ADMIN_KEY>"
```

## 8. Operating it

| Task | Command (from `AI_Gateway/deploy`) |
|---|---|
| Logs | `docker compose -f docker-compose.prod.yml logs -f gateway` |
| Update | `docker compose -f docker-compose.prod.yml pull && docker compose -f docker-compose.prod.yml up -d` |
| Memory per container | `docker stats --no-stream` |
| Backup the database | `docker compose -f docker-compose.prod.yml exec postgres pg_dump -U rust_ai rust_ai > backup.sql` |
| Add a fixed client | append `name:<new-key>[:scope]` to `GATEWAY_API_KEYS`, then `up -d` |
| Issue / revoke a runtime key | see step 9 (no restart needed) |
| Metrics (Prometheus text) | `/metrics` is blocked by Caddy on purpose. From the VM: `curl -H "Authorization: Bearer $GATEWAY_ADMIN_KEY" http://127.0.0.1:3421/metrics` (publish the port on loopback only if needed) |

Limits you can tune in `.env` (defaults in `.env.prod.example`): `MAX_INFLIGHT_INFERENCES` (concurrent model calls;
excess requests wait up to `INFERENCE_QUEUE_TIMEOUT_MS`, then get `503` + `Retry-After`), `AUTH_FAIL_LIMIT_PER_MINUTE`
(failed logins per client address before `429`), `BATCH_RETENTION_DAYS` (finished batch prompts/answers are deleted
after this many days), and the `DB_*` pool settings. Many users behind one office address share the failed-login
limit; raise it for large offices.

## 9. Issue and revoke customer keys (no restart)

Besides the fixed keys in `.env`, the gateway keeps **hashed, revocable keys in Postgres** (tables `tenants` and
`api_keys`). Only the SHA-256 hash is stored, so a database leak does not leak usable keys; revocation takes effect
on the very next request. The admin API is intentionally blocked on the public hostname, so run these **on the
server** (or through the SSH tunnel from step 7):

```bash
ADMIN=<GATEWAY_ADMIN_KEY>
# create a key for a customer (tenant is created on first use; scope is the key's authorization scope)
curl -s -X POST http://127.0.0.1:3421/v1/admin/keys -H "Authorization: Bearer $ADMIN" \
  -H "Content-Type: application/json" -d '{"tenant":"acme","scope":"role.user"}'
# -> {"key_id":"...","api_key":"gw_...","scope":"role.user",...}   copy api_key now: it is shown once

# revoke it
curl -s -X POST http://127.0.0.1:3421/v1/admin/keys/<key_id>/revoke -H "Authorization: Bearer $ADMIN"
```

Rules worth knowing: keys with **different scopes never share cached answers**, even for the same tenant, so give
a customer's admins and ordinary users different scopes. A tenant name cannot reuse a client name from
`GATEWAY_API_KEYS`. If Postgres is down, requests are rejected with 503 (authentication fails closed), while a
Redis outage only disables caching (requests still reach the model).

## 10. Before you share the URL

* **A public URL is not an open API.** Every call needs a key. Do not publish a key in the README; give a
  recruiter their own client key (`recruiter1:<key>`) and keep `DAILY_TOKEN_BUDGET` small so a leaked key
  cannot run up usage.
* Keep SSH key-only and limited to your IP; do not open 5432, 6379 or 11434 in either firewall.
* Oracle has reclaimed idle Always Free instances in the past; check the current terms and keep the demo
  lightly used or monitored.
* Rotate a key by changing it in `.env` and running `up -d`.

## 11. Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| `curl` to the hostname times out | Port 80/443 open in only one of the two firewalls. Check the VCN security list **and** the VM's iptables (step 3) |
| Browser says certificate error, `logs caddy` shows ACME failures | DNS doesn't point at the VM yet, or port 80 is blocked (Let's Encrypt needs it). Fix DNS/firewall, then `docker compose restart caddy` |
| `502` from the public URL | Proxy is up, gateway isn't: `docker compose ps`, `docker compose logs gateway` |
| `up -d` says `gateway ... is unhealthy` / Caddy `not started` | The gateway exited at start-up. **Run `cd deploy && ./check-env.sh`** (names every bad value in `.env`), then read the reason: `docker compose -f docker-compose.prod.yml logs --tail 30 gateway` (look for `invalid configuration:` or `panicked`). Caddy only starts after the gateway is healthy |
| Gateway restarts in a loop, log says "API key ... placeholder or shorter than 16" | You left an example secret in `.env`. Generate real ones with `openssl rand -hex 32` |
| `exec format error` in `docker compose logs` | Image architecture doesn't match the VM. The workflow publishes amd64 + arm64; make sure it finished and pull again |
| `pull access denied` / `unauthorized` for the image | GHCR package is still private: make it public, or `docker login ghcr.io` |
| Chat returns `404 model_unavailable` | The model name is wrong for your provider. Groq: list valid ids with `/openai/v1/models` (names look like `openai/gpt-oss-20b`). Self-hosted Ollama: `docker compose exec ollama ollama pull <model>` |
| Chat returns `502`, log says "model server rejected the gateway's credentials" | The provider API key is wrong, revoked or expired. Create a new one (console.groq.com/keys), update `.env`, `docker compose up -d` |
| Chat returns `502`, log says "model server returned 402" | The provider account has no credits or plan |
| Gateway exits: "LLM_PROVIDER=groq requires an API key" | `GROQ_API_KEY` is empty in `.env` |
| Gateway exits: "SEMANTIC_CACHE_ENABLED=true needs an embeddings endpoint" | Groq has no embeddings: set `SEMANTIC_CACHE_ENABLED=false` |
| Gateway exits: "would be sent in clear text" | You set a key with an `http://` URL to a remote host. Use `https://` |
| Many `503 overloaded` / `Retry-After` during bursts | Groq's per-model free limit was hit (or all `MAX_INFLIGHT_INFERENCES` slots are busy). Retry later, spread traffic across models, raise the queue timeout, or move to a paid plan |
| Chat returns `502/504` | The provider call failed: run `docker compose logs --tail 20 gateway` (the reason is logged: status code or connection error); first request after idle can be slow while the model loads |
| `429 rate_limited` | Per-client burst limit (30 requests, refilling 0.5/s by default). Adjust `RATE_LIMIT_*` |
| `429 budget_exceeded` | Daily token budget used up; resets at 00:00 UTC. Cache hits still work |
| Gateway exits at start: `requires CACHE_POLICY`, `CACHE_KEY_HMAC_SECRET must be at least 16...`, `PENDING_LOCK_TTL_SECONDS ... must be at least 125` | Deliberate guard rails (step 6). Set the named variable; do not weaken them |
| `docker compose up` stops with `required variable CACHE_KEY_HMAC_SECRET is missing` | Add `CACHE_KEY_HMAC_SECRET=$(openssl rand -hex 32)` to `.env` |
| Gateway exits at start about Redis password | Set a strong `REDIS_PASSWORD` in `.env`; the gateway refuses a missing or weak one in production |
| `429` with `Retry-After` on every request from one address | Failed-login throttle (too many wrong keys from that address). Wait a minute, fix the client key, or raise `AUTH_FAIL_LIMIT_PER_MINUTE` |
| `503 overloaded` with `Retry-After` | All inference slots busy. Client should retry; tune `MAX_INFLIGHT_INFERENCES` to your hardware |
| `503 auth_unavailable` | Postgres is unreachable (authentication fails closed). `docker compose ps`, `logs postgres` |
| `401` for a `gw_...` key that worked yesterday | The key was revoked (step 9), or the tenant name now clashes with a client in `GATEWAY_API_KEYS` |
| Containers killed (`OOMKilled`) | Model too large for the VM. Use a smaller model or the Arm instance; check `docker stats` |

## 12. What has and hasn't been verified

Checked with real tools before this guide was finalised (details in `docs/DEPLOYMENT_TEST_REPORT.md`): both
compose files, the workflows (`actionlint` + GitHub's schema), the Caddyfile (Caddy `validate`), the gateway running
with the exact environment the compose file produces behind real Caddy, the Dockerfile's build steps, the CI
test run on an empty database (157 tests), the smoke test, graceful shutdown, the production start-up refusals (including Redis password), the failed-login throttle and `/metrics` blocking through Caddy, and
creating, using and revoking a database key through the real stack.

**Not** verifiable without your accounts and machines, so expect to confirm them on the first run: pulling the
published image, the arm64 build, certificate issuance, Oracle's console/firewall steps, and real Groq calls (the Groq support is tested against a fake server only) and Ollama Cloud calls with a real key (the gateway's key handling is tested against a mock, not against ollama.com), Ollama model downloads.

## Sources

* InfoQ, "Oracle Quietly Halves Free Tier Ampere A1 Compute Limits": https://infoq.com/news/2026/07/oracle-cloud-free-tier-limits/
* Linuxiac summary of Oracle's current Always Free documentation: https://linuxiac.com/oracle-quietly-cuts-free-tier-ampere-a1-resources-in-half/
* Terminal Bytes, free tier breakdown incl. AMD micro: https://terminalbytes.com/oracle-cloud-free-tier-changes-2026
