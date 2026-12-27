#!/usr/bin/env bash
# Exercises auth and clip CRUD through the real gateway and clip-service.
set -euo pipefail
base=${BASE_URL:-http://localhost:8080}
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT

for _ in $(seq 1 30); do curl -fs "$base/readyz" >/dev/null && break; sleep 1; done

# call WANT METHOD PATH [curl args...]; the body is left in $tmp/body
call() {
  local want=$1 method=$2 path=$3; shift 3
  local got; got=$(curl -s -m 15 -o "$tmp/body" -w '%{http_code}' -X "$method" "$base$path" "$@")
  if [[ $got != "$want" ]]; then echo "FAIL $method $path: got $got, want $want"; cat "$tmp/body"; exit 1; fi
  echo "ok   $method $path $got"
}
field() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$tmp/body" "$1"; }

email="smoke-$(date +%s)-$RANDOM@example.com"
call 201 POST /v1/auth/signup -c "$tmp/jar" -d "{\"email\":\"$email\",\"display_name\":\"Smoke\",\"password\":\"smoke password\"}"
auth="Authorization: Bearer $(field access_token)"
call 200 POST /v1/auth/refresh -b "$tmp/jar" -c "$tmp/jar"
call 200 GET /v1/me -H "$auth"

clip='{"video_id":"0193e5a0-0000-7000-8000-000000000001","title":"Smoke","start_ms":1000,"end_ms":21000,"visibility":"public"}'
call 201 POST /v1/clips -H "$auth" -H 'Idempotency-Key: smoke-1' -d "$clip"
id=$(field id)
call 201 POST /v1/clips -H "$auth" -H 'Idempotency-Key: smoke-1' -d "$clip"
[[ $(field id) == "$id" ]] || { echo "FAIL idempotent create made a second clip"; exit 1; }
call 400 POST /v1/clips -H "$auth" -d "${clip/21000/2000}"
call 200 GET "/v1/clips?limit=5" -H "$auth"
call 404 GET "/v1/clips/$id"
call 200 PATCH "/v1/clips/$id" -H "$auth" -d '{"title":"Renamed"}'
call 204 DELETE "/v1/clips/$id" -H "$auth"
call 404 GET "/v1/clips/$id" -H "$auth"
echo "smoke test passed"
