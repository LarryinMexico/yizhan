#!/usr/bin/env bash
# Prove a running system works end to end: sign up, register an endpoint, send one
# message twice with the same idempotency key, and wait until it is delivered.
#
#   scripts/smoke.sh BASE_URL RECEIVER_URL
#
# RECEIVER_URL is where the webhook is sent, for example a https://webhook.site/<id>.
# For a private certificate authority, point CURL_CA_BUNDLE at its certificate.
set -euo pipefail

[ $# -eq 2 ] || { echo "usage: $0 BASE_URL RECEIVER_URL" >&2; exit 2; }
base=${1%/}
receiver=$2
response=""
auth=()

fail() {
  echo "SMOKE FAILED: $1" >&2
  echo "last response: $response" >&2
  exit 1
}

# request EXPECTED_STATUS METHOD PATH [curl options...]; the body ends up in $response
request() {
  local expected=$1 method=$2 path=$3 output status
  shift 3
  output=$(curl -sS -m 20 -X "$method" -w '\n%{http_code}' "$base$path" \
    -H 'Content-Type: application/json' ${auth[@]+"${auth[@]}"} "$@" 2>&1) ||
    { response=$output; fail "$method $path could not be sent"; }
  status=${output##*$'\n'}
  response=${output%$'\n'*}
  [ "$status" = "$expected" ] || fail "$method $path returned $status, expected $expected"
}

field() { python3 -c "import json, sys; print(json.load(sys.stdin)$1)" <<<"$response"; }

request 201 POST /v1/applications -d '{"name":"smoke test"}'
auth=(-H "Authorization: Bearer $(field '["api_key"]')")

endpoint=$(python3 -c 'import json, sys; print(json.dumps({"url": sys.argv[1]}))' "$receiver")
request 201 POST /v1/endpoints -d "$endpoint"

message='{"event_type":"smoke.test","payload":{"hello":"world"}}'
key="smoke-$(date +%s)-$$"
request 202 POST /v1/messages -H "Idempotency-Key: $key" -d "$message"
message_id=$(field '["id"]')
delivery_id=$(field '["deliveries"][0]["id"]')

request 200 POST /v1/messages -H "Idempotency-Key: $key" -d "$message"
[ "$(field '["id"]')" = "$message_id" ] || fail "the repeated request created a second message"

deadline=$((SECONDS + ${SMOKE_TIMEOUT_SECONDS:-60}))
while true; do
  request 200 GET "/v1/deliveries/$delivery_id"
  case $(field '["status"]') in
    succeeded) break ;;
    failed) fail "the delivery failed" ;;
  esac
  [ "$SECONDS" -lt "$deadline" ] || fail "the delivery was still pending at the deadline"
  sleep 1
done

echo "SMOKE OK"
