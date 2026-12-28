#!/usr/bin/env bash
# Kill the worker in the middle of its work and check that nothing was lost.
#
# Needs the stack with the worker running:
#   docker compose --profile dev --profile worker up -d --build --wait
# Keep the output: it is the evidence for ADR-003.
set -euo pipefail
cd "$(dirname "$0")/.."

API=${API_URL:-http://localhost:8000}
RECEIVER=${RECEIVER_URL:-http://localhost:9000}
COUNT=${COUNT:-60}

compose() { docker compose --profile dev --profile worker "$@"; }
sql() { compose exec -T postgres psql -U yizhan -d yizhan -tAc "$1"; }
field() { python3 -c "import sys, json; print(json.load(sys.stdin)['$1'])"; }

name="kill-$(date +%s)"
curl -fsS "$RECEIVER/_control/$name" -d '{"mode":"slow","delay":1}' >/dev/null

signup=$(curl -fsS "$API/v1/applications" -H 'Content-Type: application/json' -d "{\"name\":\"$name\"}")
application_id=$(echo "$signup" | field id)
auth="Authorization: Bearer $(echo "$signup" | field api_key)"
curl -fsS "$API/v1/endpoints" -H "$auth" -H 'Content-Type: application/json' \
  -d "{\"url\":\"http://mock-receiver:9000/hook/$name\"}" >/dev/null

echo "sending $COUNT messages to a receiver that takes 1 s each"
for i in $(seq "$COUNT"); do
  curl -fsS "$API/v1/messages" -H "$auth" -H 'Content-Type: application/json' \
    -d "{\"event_type\":\"crash.test\",\"payload\":{\"number\":$i}}" >/dev/null
done
sleep 2

count() { sql "SELECT count(*) FROM deliveries WHERE application_id='$application_id' AND $1"; }
compose kill -s SIGKILL worker
echo "worker killed with $(count "status='succeeded'")/$COUNT delivered"
compose start worker

for _ in $(seq 120); do
  [ "$(count "status='pending'")" = 0 ] && break
  sleep 1
done

succeeded=$(count "status='succeeded'")
attempts=$(sql "SELECT count(*) FROM attempts a JOIN deliveries d ON d.id = a.delivery_id
                WHERE d.application_id='$application_id'")
received=$(curl -fsS "$RECEIVER/_received/$name" | python3 -c 'import sys, json; print(len(json.load(sys.stdin)))')

echo "delivered:        $succeeded/$COUNT"
echo "attempt rows:     $attempts"
echo "requests arrived: $received (more than $COUNT means some were sent twice)"
if [ "$succeeded" = "$COUNT" ] && [ "$attempts" = "$COUNT" ]; then
  echo "OK: nothing lost, no duplicate attempt rows"
else
  echo "FAILED" >&2
  exit 1
fi
