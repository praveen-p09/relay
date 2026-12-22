#!/usr/bin/env bash
# Usage: bash deploy.sh relay   start or update Relay only (messages nobody)
#        bash deploy.sh bot     start or update everything, and take over the live bot
set -euo pipefail
cd "$(dirname "$0")"

get() { sed -n "s/^$1=//p" .env; }
set_value() { sed -i "s|^$1=.*|$1=$2|" .env; }

if [ ! -f .env ]; then
  (umask 077 && cp .env.example .env)
  set_value POSTGRES_PASSWORD "$(openssl rand -hex 32)"
  set_value ADMIN_TOKEN "$(openssl rand -hex 32)"
  echo "Created deploy/.env. Fill in the empty values (except RELAY_API_KEY), then run this again."
  exit 0
fi

for name in POSTGRES_PASSWORD ADMIN_TOKEN DOMAIN TELEGRAM_BOT_TOKEN SUPABASE_URL SUPABASE_KEY \
  CLIST_USERNAME CLIST_API_KEY; do
  [ -n "$(get "$name")" ] || { echo "$name is empty in deploy/.env" >&2; exit 1; }
done

case "${1:-}" in
relay)
  docker compose up -d --build --wait api publisher dispatcher delivery backup
  if [ -z "$(get RELAY_API_KEY)" ]; then
    key=$(docker compose exec -T api python - <<'PY'
import json, os, urllib.request as u
request = u.Request(
    "http://localhost:8000/v1/tenants",
    data=json.dumps({"name": "algoalarm"}).encode(),
    headers={"Authorization": f"Bearer {os.environ['ADMIN_TOKEN']}", "Content-Type": "application/json"},
)
print(json.load(u.urlopen(request))["api_key"])
PY
    )
    set_value RELAY_API_KEY "$key"
    echo "Created the API key for AlgoAlarm."
  fi
  echo "Relay is running."
  ;;
bot)
  [ -n "$(get RELAY_API_KEY)" ] || { echo "Run 'bash deploy.sh relay' first." >&2; exit 1; }
  docker compose up -d --build --wait
  echo "The bot is running at https://$(get DOMAIN)"
  ;;
*)
  sed -n '2,3p' "$0"
  exit 1
  ;;
esac
