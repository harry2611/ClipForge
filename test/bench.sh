#!/usr/bin/env bash
# Measures ClipForge on a stack of its own, which is deleted afterwards. Your
# normal stack must be stopped, because both use the same ports.
#   test/bench.sh          everything, about 15 minutes
#   test/bench.sh load     only the load test
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -n $(docker compose ps -q) ]]; then
  echo "Run 'make down' first. Its data is kept." >&2; exit 1
fi
if command -v caffeinate >/dev/null; then # macOS
  if pmset -g batt | grep -q 'Battery Power'; then
    echo "Plug the laptop in: on battery it slows down, and it may sleep." >&2; exit 1
  fi
  caffeinate -i -w $$ & # no sleeping until this script ends
fi
export COMPOSE_PROJECT_NAME=clipforge-bench OTEL_TRACES_SAMPLER=parentbased_traceidratio OTEL_TRACES_SAMPLER_ARG=0.01
tmp=$(mktemp -d)
trap 'docker compose down -v >/dev/null 2>&1; rm -rf "$tmp"' EXIT
docker compose build -q
docker compose up -d --quiet-pull 2>/dev/null
for _ in $(seq 60); do curl -fs localhost:8080/readyz >/dev/null && break; sleep 1; done

if [[ ${1:-all} != chaos ]]; then
  python3 test/seed.py >"$tmp/seed.json"
  load() { SEED="$tmp/seed.json" RATE=$1 DURATION=$2 k6 run -q --log-output=none test/load.js; sleep 5; }
  echo "Times are [p50, p95, p99] in milliseconds."
  load 200 10s >/dev/null # warm up
  echo "== steady, three times"
  for _ in 1 2 3; do load "${STEADY:-500}" 60s; done
  echo "== rising"
  for r in ${RATES:-1000 1500 2000 2500 3000 4000}; do load "$r" 20s; done
fi
if [[ ${1:-all} != load ]]; then
  echo "== chaos"
  python3 test/chaos.py --rounds "${ROUNDS:-5}"
fi
