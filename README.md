# Webhook Delivery & Retry Engine

A production-style, PostgreSQL-backed webhook dispatcher built with **FastAPI**, **async SQLAlchemy 2.0 (`asyncpg`)**, **Alembic**, and **PostgreSQL 16**. Designed for correctness under failure—without external brokers like Redis, Celery, or Kafka.

## Key Features

- **Race-Safe Idempotent Ingestion (`POST /events`)**: Uses PostgreSQL unique constraints with `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING` and canonical SHA-256 `request_hash` verification to safely replay identical requests (`200 OK`) and reject key reuse with mismatched payloads (`409 Conflict`).
- **Concurrent Worker Dispatch (`app/worker.py`)**: Two-phase async worker claims due rows using `SELECT ... FOR UPDATE SKIP LOCKED` and commits before making outbound HTTP calls, preventing database lock contention and duplicate deliveries across concurrent workers.
- **HMAC-SHA256 Request Signing (`app/signing.py`)**: Generates per-endpoint `whsec_` secrets and signs outbound payloads with timestamped `X-Webhook-Signature` (`v1=...`) headers.
- **Retries, Backoff & Dead-Letter Queue**: Applies capped exponential backoff with full jitter on retryable failures (`5xx`, timeouts, `408`/`429`), marks permanent `4xx` responses `dead` immediately, logs every attempt in `delivery_attempts`, and exposes atomic replay via `POST /deliveries/{delivery_id}/replay`.
- **SSRF Protection (`app/security.py`)**: Validates target schemes and resolves hostnames to reject loopback, private, link-local, and non-global IP ranges in both the API and worker (with `follow_redirects=False` in `httpx`).
- **Observability & CI**: Emits structured JSON logs with delivery/attempt context and runs Alembic migration round-trips (`upgrade` → `downgrade` → `upgrade`) plus the full `pytest` suite against a `postgres:16-alpine` service container in GitHub Actions.

## Quick Start

```bash
# 1. Start PostgreSQL 16
docker compose up -d --wait

# 2. Install dependencies
python -m pip install -e ".[dev]"

# 3. Apply database migrations
python -m alembic upgrade head

# 4. Run the API
python -m uvicorn app.main:app --reload

# 5. Run the async worker (in a second terminal)
python -m app.worker
