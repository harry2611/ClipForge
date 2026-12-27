#!/usr/bin/env bash
# Exercises auth, a resumed upload, transcoding and clip CRUD through the real
# services. Needs ffmpeg to make a test video.
set -euo pipefail
base=${BASE_URL:-http://localhost:8080}
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
trap 'echo "FAIL at line $LINENO"' ERR

for _ in $(seq 1 30); do curl -fs "$base/readyz" >/dev/null && break; sleep 1; done

# call WANT METHOD PATH [curl args...]; the body is left in $tmp/body
call() {
  local want=$1 method=$2 path=$3; shift 3
  local got; got=$(curl -s -m 15 -o "$tmp/body" -w '%{http_code}' -X "$method" "$base$path" "$@")
  if [[ $got != "$want" ]]; then echo "FAIL $method $path: got $got, want $want"; cat "$tmp/body"; exit 1; fi
  echo "ok   $method $path $got"
}
# field EXPR evaluates e.g. ["parts"][0]["url"] against the last body
field() { python3 -c 'import json,sys; print(eval("b"+sys.argv[2], {"b": json.load(open(sys.argv[1]))}))' "$tmp/body" "$1"; }
expect() { [[ $1 == "$2" ]] || { echo "FAIL $3: got $1, want $2"; exit 1; }; }

email="smoke-$(date +%s)-$RANDOM@example.com"
call 201 POST /v1/auth/signup -c "$tmp/jar" -d "{\"email\":\"$email\",\"display_name\":\"Smoke\",\"password\":\"smoke password\"}"
auth="Authorization: Bearer $(field '["access_token"]')"
call 200 POST /v1/auth/refresh -b "$tmp/jar" -c "$tmp/jar"
call 200 GET /v1/me -H "$auth"

# About 15 MB, so two parts. Send one, "lose the connection", then resume.
ffmpeg -v error -f lavfi -i testsrc2=size=1280x720:rate=30 -f lavfi -i sine -t 30 \
  -c:v libx264 -preset ultrafast -b:v 4M -c:a aac -f mp4 "$tmp/video"
size=$(wc -c <"$tmp/video" | tr -d ' ')
call 201 POST /v1/uploads -H "$auth" -d "{\"filename\":\"smoke.mp4\",\"content_type\":\"video/mp4\",\"size_bytes\":$size}"
video=$(field '["id"]'); part_size=$(field '["part_size"]')
send_part() {
  call 200 POST "/v1/uploads/$video/parts" -H "$auth" -d "{\"part_numbers\":[$1]}"
  dd if="$tmp/video" of="$tmp/part" bs="$part_size" skip=$(($1 - 1)) count=1 2>/dev/null
  expect "$(curl -s -m 30 -o /dev/null -w '%{http_code}' -T "$tmp/part" "$(field '["parts"][0]["url"]')")" 200 "PUT part $1"
}
clip="{\"video_id\":\"$video\",\"title\":\"Smoke\",\"start_ms\":1000,\"end_ms\":21000,\"visibility\":\"public\"}"
send_part 1
call 409 POST "/v1/uploads/$video/complete" -H "$auth"
call 409 POST /v1/clips -H "$auth" -d "$clip"
call 200 GET "/v1/uploads/$video" -H "$auth"
expect "$(field '["uploaded_parts"]')" "[1]" "resume state"
send_part 2
call 200 POST "/v1/uploads/$video/complete" -H "$auth"
call 200 POST "/v1/uploads/$video/complete" -H "$auth"

call 201 POST /v1/clips -H "$auth" -H 'Idempotency-Key: smoke-1' -d "$clip"
id=$(field '["id"]')
call 201 POST /v1/clips -H "$auth" -H 'Idempotency-Key: smoke-1' -d "$clip"
expect "$(field '["id"]')" "$id" "idempotent create"
call 400 POST /v1/clips -H "$auth" -d "${clip/21000/2000}"
call 200 GET "/v1/clips?limit=5" -H "$auth"

for _ in $(seq 1 60); do
  curl -s -m 5 "$base/v1/clips/$id" -H "$auth" >"$tmp/body"
  state=$(field '["status"]'); [[ $state == ready || $state == failed ]] && break; sleep 1
done
expect "$state" ready "clip status"
echo "ok   clip is ready"
call 200 GET "/v1/clips/$id" # ready, so anyone may see it
playback=$(field '["playback_url"]')
expect "$(curl -s -m 10 -o /dev/null -w '%{http_code}' "$(field '["poster_url"]')")" 200 "poster"
seconds=$(ffprobe -v error -show_entries format=duration -of csv=p=0 "$playback")
expect "${seconds%.*}" 20 "playable length"
expect "$(curl -s -m 10 -o /dev/null -w '%{http_code}' "${playback%/clips/*}/sources/$video")" 403 "source stays private"
echo "ok   clip plays for ${seconds}s"

# in_feed FEED succeeds when the clip is listed; events take a moment to arrive.
in_feed() {
  curl -s -m 5 "$base/v1/feed/$1?limit=50" >"$tmp/body"
  [[ $(field '["clips"] and any(c["id"] == "'"$id"'" for c in b["clips"])') == True ]]
}
wait_for() { for _ in $(seq 1 40); do "$@" && return; sleep 0.25; done; echo "FAIL waiting for: $*"; exit 1; }
gone() { ! in_feed "$1"; }
views() { in_feed recent && [[ $(field '["clips"] and [c["views"] for c in b["clips"] if c["id"] == "'"$id"'"][0]') == "$1" ]]; }
wait_for in_feed recent
call 204 POST "/v1/clips/$id/views" -H "$auth"
call 204 POST "/v1/clips/$id/views" -H "$auth" # same viewer, so not counted
call 204 POST "/v1/clips/$id/views"
wait_for views 2
echo "ok   clip is in the feed with 2 views"

call 200 PATCH "/v1/clips/$id" -H "$auth" -d '{"title":"Renamed"}'
call 204 DELETE "/v1/clips/$id" -H "$auth"
call 404 GET "/v1/clips/$id" -H "$auth"
wait_for gone recent
wait_for gone trending
echo "ok   deleted clip left the feeds"
echo "smoke test passed"
