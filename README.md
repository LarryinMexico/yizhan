# Yizhan

Yizhan is a multi-tenant webhook delivery platform: call one API to send an event, and it is
stored, queued in Kafka, signed, delivered, retried on failure, and every attempt recorded.
It is a learning-first portfolio project built with Python, FastAPI, PostgreSQL, Kafka and Redis.

**Status:** not deployed, so there is no live URL yet. The delivery worker's core
(`worker.py`) and the retry delay (`backoff.py`) are being written by hand and are still
empty skeletons: **messages are accepted and queued but not yet delivered.** Their tests are
marked as expected failures or skipped until then.

```mermaid
flowchart LR
    client[Your service] -->|POST /v1/messages| api[API]
    api --> db[(PostgreSQL)]
    api --> kafka{{Kafka}}
    api --- redis[(Redis: rate limits)]
    kafka --> worker[Worker]
    worker -->|signed POST| receiver[Your endpoint]
    worker --> db
    worker -->|gave up| dlq{{Dead-letter topic}}
    scheduler[Retry scheduler] -->|due retries| kafka
    db --> scheduler
```

## Delivery guarantees

- **At least once.** An endpoint may receive the same message more than once;
  deduplicate on `Yizhan-Message-Id`.
- **No ordering.**
- **Retries:** up to 8 attempts, waiting about 10 s, 1 min, 5 min, 30 min, 2 h, 6 h and
  12 h (±20 %) after each failure; then the delivery is `failed`. It can be replayed.
- **Known gap (deliberate until phase 2):** if the API dies between committing a message
  and publishing it, that delivery stays `pending` and is never sent
  ([contracts, section 3](docs/design/contracts.md)).

## Quickstart

Requires Docker.

```bash
# 1. start everything (API, scheduler, PostgreSQL, Kafka, Redis, a mock receiver)
docker compose --profile dev up -d --build --wait

# 2. sign up (the key is shown only once)
API_KEY=$(curl -s localhost:8000/v1/applications -H 'Content-Type: application/json' \
  -d '{"name":"demo"}' | python3 -c 'import sys, json; print(json.load(sys.stdin)["api_key"])')

# 3. register an endpoint: the mock receiver (the reply shows its signing secret once)
curl -s localhost:8000/v1/endpoints -H "Authorization: Bearer $API_KEY" \
  -H 'Content-Type: application/json' -d '{"url":"http://mock-receiver:9000/hook/demo"}'

# 4. send a message (repeating it with the same Idempotency-Key creates nothing new)
curl -s localhost:8000/v1/messages -H "Authorization: Bearer $API_KEY" \
  -H 'Idempotency-Key: order-1' -H 'Content-Type: application/json' \
  -d '{"event_type":"invoice.paid","payload":{"amount":42}}'

# 5. see what happened to it
curl -s localhost:8000/v1/deliveries -H "Authorization: Bearer $API_KEY"
```

- Delivery log page: <http://localhost:8000/dashboard> (paste the API key).
- API reference: <http://localhost:8000/docs>.
- What the mock receiver got: <http://localhost:9000/_received/demo> (empty without the worker).
- The worker is in its own profile until it is written:
  `docker compose --profile dev --profile worker up -d --build --wait`.

## Development

Requires [uv](https://docs.astral.sh/uv/) as well.

```bash
uv run pytest -m "unit or integration"   # needs Docker: real PostgreSQL, Kafka, Redis
uv run pytest -m e2e                     # a separate compose stack, on its own ports
uv run ruff check . && uv run ruff format --check .
scripts/kill_worker_test.sh              # kill the worker mid-batch, check nothing is lost
scripts/smoke.sh BASE_URL RECEIVER_URL   # one message end to end against a running system
```

## Documents

- [Design spec](docs/superpowers/specs/2026-11-12-webhook-delivery-platform-design.md): what and why
- [Contracts](docs/design/contracts.md): schemas, API, record formats, algorithms
- [Receiving webhooks](docs/receiving-webhooks.md): verifying signatures
- [Deploying to AWS](docs/runbooks/deploy-aws.md)
- [Testing standard](docs/testing.md)
- [Architecture decision records](docs/adr/)
