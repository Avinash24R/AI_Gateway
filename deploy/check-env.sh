#!/usr/bin/env bash
# Pre-flight check for deploy/.env. Run it from this folder BEFORE `docker compose up`:
#   ./check-env.sh            # checks .env
#   ./check-env.sh other.env  # checks another file
# It prints the exact problem for each mistake that makes the gateway refuse to start.
# It never prints secret values.
set -u
FILE="${1:-.env}"
fail=0
bad() { echo "  [FAIL] $*"; fail=1; }
ok()  { echo "  [ ok ] $*"; }

[ -f "$FILE" ] || { echo "[FAIL] $FILE not found. Run: cp .env.prod.example .env"; exit 1; }

if grep -q $'\r' "$FILE"; then
  bad "$FILE has Windows (CRLF) line endings: every value ends with a hidden \\r. Fix: sed -i 's/\\r\$//' $FILE"
fi

get() { grep -E "^$1=" "$FILE" | tail -n1 | cut -d= -f2-; }
placeholder() { case "$1" in *change-me*|*replace-with*|*paste-your*|*example.com*|"") return 0;; esac; return 1; }

secret() { # name, min_len
  local v; v="$(get "$1")"
  if [ -z "$v" ]; then bad "$1 is empty or missing"; return; fi
  if placeholder "$v"; then bad "$1 still has the example/placeholder value. Generate one: openssl rand -hex 32"; return; fi
  if [ "${#v}" -lt "${2:-16}" ]; then bad "$1 is shorter than ${2:-16} characters"; return; fi
  case "$v" in \"*|\'*) bad "$1 is wrapped in quotes: remove them"; return;; esac
  if [ "$1" = POSTGRES_PASSWORD ] || [ "$1" = REDIS_PASSWORD ]; then
    if printf '%s' "$v" | grep -q '[^A-Za-z0-9._~-]'; then
      bad "$1 contains characters that break the connection URL (/ @ : + = etc). Use: openssl rand -hex 24"; return
    fi
  fi
  ok "$1 looks fine"
}

echo "Checking $FILE"
secret POSTGRES_PASSWORD 16
secret REDIS_PASSWORD 16
secret CACHE_KEY_HMAC_SECRET 16
secret GATEWAY_ADMIN_KEY 16

# DOMAIN
d="$(get DOMAIN)"
if [ -z "$d" ] || placeholder "$d"; then bad "DOMAIN is empty or still gateway.example.com"; else ok "DOMAIN=$d"; fi

# GATEWAY_API_KEYS: name:key[:scope],name:key[:scope]
keys="$(get GATEWAY_API_KEYS)"
if [ -z "$keys" ]; then bad "GATEWAY_API_KEYS is empty"
else
  okk=1
  IFS=',' read -ra parts <<< "$keys"
  for p in "${parts[@]}"; do
    name="${p%%:*}"; rest="${p#*:}"; key="${rest%%:*}"
    if [ "$name" = "$p" ] || [ -z "$name" ]; then bad "GATEWAY_API_KEYS entry '${name:-?}' must look like name:key"; okk=0; continue; fi
    if placeholder "$key" || [ "${#key}" -lt 16 ]; then bad "client '$name': key is a placeholder or under 16 characters"; okk=0; fi
  done
  [ "$okk" = 1 ] && ok "GATEWAY_API_KEYS has ${#parts[@]} client(s)"
fi

# Model provider
prov="$(get LLM_PROVIDER)"; prov="${prov:-groq}"
llmkey="$(get LLM_API_KEY)"
case "$prov" in
  groq)
    gkey="${llmkey:-$(get GROQ_API_KEY)}"
    if [ -z "$gkey" ] || placeholder "$gkey"; then
      bad "LLM_PROVIDER=groq but GROQ_API_KEY is empty/placeholder (create one at https://console.groq.com/keys)"
    else ok "Groq with an API key"; fi
    case "$gkey" in *\"*|*\'*|*" "*) bad "the Groq API key has quotes or spaces: paste the bare key";; esac
    [ -n "$(get LLM_BASE_URL)" ] && case "$(get LLM_BASE_URL)" in https://*) ;; *) bad "LLM_BASE_URL must start with https:// when a key is used";; esac
    [ "$(get SEMANTIC_CACHE_ENABLED)" = true ] && bad "SEMANTIC_CACHE_ENABLED=true is refused with Groq (no embeddings endpoint): set it to false";;
  ollama)
    url="$(get LLM_BASE_URL)"; [ -z "$url" ] && url="$(get OLLAMA_BASE_URL)"; url="${url:-https://ollama.com}"
    okey="${llmkey:-$(get OLLAMA_API_KEY)}"
    case "$url" in
      https://ollama.com*|https://*.ollama.com*)
        if [ -z "$okey" ] || placeholder "$okey"; then
          bad "Ollama Cloud URL but no API key (create one at https://ollama.com/settings/keys)"
        else ok "Ollama Cloud URL with an API key"; fi;;
      http://ollama:*)
        ok "bundled Ollama container: start with --profile with-ollama and pull the models"
        [ -n "$okey" ] && bad "an API key is set but the URL is plain http (the gateway refuses to send a key that way); empty it";;
      http://*)
        [ -n "$okey" ] && bad "an API key with a plain http:// URL is refused (key would travel in clear text): use https://"
        ok "custom model server $url";;
      *) bad "the Ollama base URL must start with http:// or https://";;
    esac;;
  *) bad "LLM_PROVIDER must be groq or ollama (got '$prov')";;
esac

# Cache policy
pol="$(get CACHE_POLICY)"; pol="${pol:-tirac}"
case "$pol" in tirac|basic) ok "CACHE_POLICY=$pol";; *) bad "CACHE_POLICY must be tirac or basic";; esac
[ "$pol" = basic ] && bad "CACHE_POLICY=basic is refused in production unless ALLOW_BASIC_CACHE_IN_PRODUCTION=true"

# Models set?
for m in ROUTER_SMALL_MODEL ROUTER_LARGE_MODEL; do [ -z "$(get $m)" ] && echo "  [warn] $m not set: compose defaults apply"; done

echo
if [ "$fail" = 0 ]; then echo "All checks passed. Next: docker compose -f docker-compose.prod.yml up -d"; else
  echo "Fix the [FAIL] lines above, then run this again."; fi
exit "$fail"
