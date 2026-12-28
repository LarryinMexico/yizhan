.PHONY: up down logs test lint fmt

up:
	docker compose --profile dev up -d --build --wait

down:
	docker compose down

logs:
	docker compose logs -f

test:
	uv run pytest -m unit

lint:
	uv run ruff check . && uv run ruff format --check .

fmt:
	uv run ruff format . && uv run ruff check --fix .
