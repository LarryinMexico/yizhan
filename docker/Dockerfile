# Stage 1: build the virtualenv. Dependencies first, source second, so editing code
# does not invalidate the (slow) dependency layer.
FROM python:3.13.18-slim-bookworm AS builder
COPY --from=ghcr.io/astral-sh/uv:0.8.3 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /app

COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project --no-editable

COPY src ./src
RUN uv sync --frozen --no-dev --no-editable

# Stage 2: slim runtime image with only the virtualenv, running as a non-root user.
FROM python:3.13.18-slim-bookworm
RUN useradd --system --uid 10001 --no-create-home yizhan
COPY --from=builder /app/.venv /app/.venv
WORKDIR /app
COPY alembic.ini ./
COPY migrations ./migrations
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1
USER yizhan
EXPOSE 8000
CMD ["uvicorn", "yizhan.api.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--no-proxy-headers"]
