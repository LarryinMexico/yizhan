# Yizhan

A multi-tenant webhook delivery platform: call one API to send an event, and Yizhan queues it,
signs it, delivers it, retries failures, and records every attempt. It is a learning-first
portfolio project and is still at the skeleton stage (health and readiness endpoints only).

## Quickstart

Requires Docker and [uv](https://docs.astral.sh/uv/).

```bash
docker compose up -d --build --wait
curl localhost:8000/readyz
```

Then send an event. API documentation is at `http://localhost:8000/docs`.

```bash
# 1. sign up (the key is shown only once)
API_KEY=$(curl -s localhost:8000/v1/applications -H 'Content-Type: application/json' \
  -d '{"name":"demo"}' | python3 -c 'import sys, json; print(json.load(sys.stdin)["api_key"])')

# 2. register an endpoint
curl -s localhost:8000/v1/endpoints -H "Authorization: Bearer $API_KEY" \
  -H 'Content-Type: application/json' -d '{"url":"https://example.com/hook"}'

# 3. send a message (repeating it with the same Idempotency-Key creates nothing new)
MESSAGE_ID=$(curl -s localhost:8000/v1/messages -H "Authorization: Bearer $API_KEY" \
  -H 'Idempotency-Key: order-1' -H 'Content-Type: application/json' \
  -d '{"event_type":"invoice.paid","payload":{"amount":42}}' \
  | python3 -c 'import sys, json; print(json.load(sys.stdin)["id"])')

# 4. read it back
curl -s localhost:8000/v1/messages/$MESSAGE_ID -H "Authorization: Bearer $API_KEY"
```

Run the tests (Docker must be running):

```bash
uv run pytest -m "unit or integration"
```

Design documents live in [`docs/`](docs/).
