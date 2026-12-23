# Yizhan

A multi-tenant webhook delivery platform: call one API to send an event, and Yizhan queues it,
signs it, delivers it, retries failures, and records every attempt. It is a learning-first
portfolio project and is still at the skeleton stage (health and readiness endpoints only).

## Quickstart

Requires Docker and [uv](https://docs.astral.sh/uv/).

```bash
docker compose up -d --build --wait
curl localhost:8000/readyz

uv run pytest -m "unit or integration"
```

Design documents live in [`docs/`](docs/).
