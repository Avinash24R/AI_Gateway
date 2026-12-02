# Deploying to Oracle Cloud (free tier) with HTTPS

Goal: a public URL like `https://gateway.<your-domain>/health` that anyone can reach, with chat/batch/usage
endpoints protected by API keys, HTTPS certificates handled automatically, and Postgres/Redis never exposed.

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
nano .env        # set DOMAIN, POSTGRES_PASSWORD, GATEWAY_API_KEYS, GATEWAY_ADMIN_KEY, models
```

Generate every secret with `openssl rand -hex 32`. The gateway **refuses to start** with a short or
placeholder key. `.env` is git-ignored; never commit it.

```bash
docker compose -f docker-compose.prod.yml --profile with-ollama up -d     # A1: gateway + models
# or, without local models (micro VM, or a model server elsewhere):
docker compose -f docker-compose.prod.yml up -d

# A1 only: download the models you named in .env
docker compose -f docker-compose.prod.yml exec ollama ollama pull qwen2.5:0.5b
docker compose -f docker-compose.prod.yml exec ollama ollama pull qwen2.5:1.5b
# optional semantic cache:  ollama pull all-minilm   and set SEMANTIC_CACHE_ENABLED=true
```

## 7. Verify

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
| Add a client | append `name:<new-key>` to `GATEWAY_API_KEYS`, then `up -d` |

## 9. Before you share the URL

* **A public URL is not an open API.** Every call needs a key. Do not publish a key in the README; give a
  recruiter their own client key (`recruiter1:<key>`) and keep `DAILY_TOKEN_BUDGET` small so a leaked key
  cannot run up usage.
* Keep SSH key-only and limited to your IP; do not open 5432, 6379 or 11434 in either firewall.
* Oracle has reclaimed idle Always Free instances in the past; check the current terms and keep the demo
  lightly used or monitored.
* Rotate a key by changing it in `.env` and running `up -d`.

## Sources

* InfoQ, "Oracle Quietly Halves Free Tier Ampere A1 Compute Limits": https://infoq.com/news/2026/07/oracle-cloud-free-tier-limits/
* Linuxiac summary of Oracle's current Always Free documentation: https://linuxiac.com/oracle-quietly-cuts-free-tier-ampere-a1-resources-in-half/
* Terminal Bytes, free tier breakdown incl. AMD micro: https://terminalbytes.com/oracle-cloud-free-tier-changes-2026
