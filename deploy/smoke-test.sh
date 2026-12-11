#!/usr/bin/env bash
# Post-deployment check. Run from anywhere (needs only bash + curl):
#   ./smoke-test.sh https://gateway.example.com <client-api-key>
# Exits non-zero if any check fails, so it can also run in CI or a cron job.
set -u

BASE="${1:-}"
KEY="${2:-}"
if [[ -z "$BASE" || -z "$KEY" ]]; then
  echo "usage: $0 <base-url> <client-api-key>" >&2
  exit 2
fi
BASE="${BASE%/}"

pass=0
fail=0
ok()   { echo "  PASS  $1"; pass=$((pass + 1)); }
bad()  { echo "  FAIL  $1"; [[ -n "${2:-}" ]] && echo "        hint: $2"; fail=$((fail + 1)); }

status() { curl -sS -o /dev/null -m 60 -w '%{http_code}' "$@" 2>/dev/null || echo 000; }

BODY='{"model":"auto","messages":[{"role":"user","content":"Reply with the single word: pong"}],"max_tokens":16}'
chat() { curl -sS -m 120 -D - -o /tmp/smoke_body.$$ "$BASE/v1/chat/completions" \
           -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" -d "$BODY" 2>/dev/null; }

echo "Smoke test against $BASE"

code=$(status "$BASE/health")
[[ "$code" == "200" ]] && ok "GET /health -> 200" \
  || bad "GET /health -> $code" "000 = DNS/ports/TLS problem (check the security list AND the VM's iptables, then 'docker compose logs caddy'); 502 = proxy is up but the gateway is not ('docker compose ps' and 'docker compose logs gateway')"

code=$(status -X POST "$BASE/v1/chat/completions" -H "Content-Type: application/json" -d "$BODY")
[[ "$code" == "401" ]] && ok "request without a key is rejected (401)" || bad "request without a key -> $code (expected 401)"

code=$(status "$BASE/v1/usage" -H "Authorization: Bearer definitely-not-a-key")
[[ "$code" == "401" ]] && ok "wrong key is rejected (401)" || bad "wrong key -> $code (expected 401)"

headers=$(chat)
code=$(echo "$headers" | head -1 | awk '{print $2}')
if [[ "$code" == "200" ]]; then
  ok "chat completion -> 200"
  echo "$headers" | grep -qi '^x-gateway-route:' && ok "routing header present" || bad "x-gateway-route header missing"
  headers2=$(chat)
  if echo "$headers2" | grep -qi '^x-gateway-cache: exact'; then
    ok "repeat request served from the exact cache"
  else
    bad "repeat request was not a cache hit" "is CACHE_ENABLED=true and Redis healthy? 'docker compose logs gateway redis'"
  fi
else
  case "$code" in
    404) hint="the model name is not available: check ROUTER_SMALL_MODEL / ROUTER_LARGE_MODEL in .env (Groq: curl -H \"Authorization: Bearer \$GROQ_API_KEY\" https://api.groq.com/openai/v1/models)" ;;
    429) hint="gateway rate limit or daily token budget reached; wait, or raise DAILY_TOKEN_BUDGET" ;;
    502|503|504) hint="the model provider call failed: run docker compose logs --tail 20 gateway (bad or missing API key, no credits, provider down)" ;;
    *) hint="docker compose logs gateway" ;;
  esac
  bad "chat completion -> ${code:-no response}" "$hint"
fi

code=$(status "$BASE/v1/usage?hours=1" -H "Authorization: Bearer $KEY")
[[ "$code" == "200" ]] && ok "GET /v1/usage -> 200" || bad "GET /v1/usage -> $code"

code=$(status "$BASE/v1/admin/usage" -H "Authorization: Bearer $KEY")
[[ "$code" == "404" ]] && ok "admin report is NOT exposed publicly (404)" \
  || bad "GET /v1/admin/usage -> $code (expected 404 from the proxy)" "keep the @admin block in deploy/Caddyfile"

if [[ "$BASE" == https://* ]]; then
  code=$(status "$BASE/health")   # curl verifies the certificate by default
  [[ "$code" == "200" ]] && ok "TLS certificate is valid" || bad "TLS verification failed"
fi

rm -f /tmp/smoke_body.$$
echo
echo "$pass passed, $fail failed"
[[ "$fail" -eq 0 ]]
