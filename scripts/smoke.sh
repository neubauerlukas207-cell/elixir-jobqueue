#!/usr/bin/env bash
# Smoke test: spustí aplikaci, přes HTTP zařadí úlohy, ověří jejich stav,
# restartuje aplikaci a ověří, že úlohy přežily (perzistence v DETS).
set -euo pipefail

PORT="${PORT:-4000}"
BASE="http://localhost:$PORT"
export PORT JOB_QUEUE_DATA_DIR="${JOB_QUEUE_DATA_DIR:-$(mktemp -d)}"
LOG="${LOG:-smoke.log}"

start_app() {
  mix run --no-halt >> "$LOG" 2>&1 &
  APP_PID=$!
  for _ in $(seq 1 60); do
    if curl -sf "$BASE/health" > /dev/null; then return 0; fi
    sleep 0.5
  done
  echo "aplikace nenaběhla"; cat "$LOG"; exit 1
}

stop_app() {
  kill "$APP_PID"
  wait "$APP_PID" || true
}

post() { curl -sf -X POST "$BASE/jobs" -H 'content-type: application/json' -d "$1"; }

wait_for_state() { # id stav
  for _ in $(seq 1 40); do
    state=$(curl -sf "$BASE/jobs/$1" | jq -r .state)
    if [ "$state" = "$2" ]; then return 0; fi
    sleep 0.25
  done
  echo "úloha $1 je ve stavu $state, čekán $2"; exit 1
}

start_app

echo "== úspěšná úloha"
ok_id=$(post '{"worker": "echo", "args": {"msg": "ahoj"}, "priority": 0}' | jq -r .id)
wait_for_state "$ok_id" completed
curl -sf "$BASE/jobs/$ok_id" | jq -e '.attempt == 1 and (.result | contains("ahoj"))' > /dev/null

echo "== opakování a dead-letter fronta"
dead_id=$(post '{"worker": "flaky", "args": {"succeed_on": 99}, "max_attempts": 2}' | jq -r .id)
wait_for_state "$dead_id" dead
curl -sf "$BASE/jobs?state=dead" | jq -e --arg id "$dead_id" '[.jobs[].id] | index($id) != null' > /dev/null

echo "== naplánovaná úloha"
later_id=$(post '{"worker": "echo", "schedule_in": 600000}' | jq -r .id)
curl -sf "$BASE/stats" | tee /dev/stderr | jq -e '.completed == 1 and .dead == 1 and .scheduled == 1' > /dev/null

echo "== neplatný požadavek"
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/jobs" -H 'content-type: application/json' -d '{"worker": "rm"}')
test "$code" = 422

echo "== restart aplikace"
stop_app
start_app
curl -sf "$BASE/jobs/$later_id" | jq -e '.state == "scheduled"' > /dev/null
curl -sf "$BASE/jobs/$ok_id" | jq -e '.state == "completed"' > /dev/null
curl -sf "$BASE/stats" | jq -e '.completed == 1 and .dead == 1 and .scheduled == 1' > /dev/null
stop_app

echo "smoke test OK"
