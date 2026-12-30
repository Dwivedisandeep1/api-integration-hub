# API Integration Hub

Unified backend gateway for integrating third-party APIs into applications and automation pipelines, built with retry policies, sliding-window rate limiting, idempotency keys, and HMAC-signed webhook verification.

## Architecture

```mermaid
flowchart LR
    APP["Client Apps / Workflows"] --> API["FastAPI Gateway"]
    API --> HUB["IntegrationHubService"]
    HUB --> ID["Idempotency Store\n(SQLite)"]
    HUB --> RL["Sliding-Window\nRate Limiter"]
    HUB --> RT["Exponential Backoff\nRetry Runner"]
    RT --> REG["Connector Registry\n(Slack, CRM, Billing)"]
    EXT["External Webhooks"] --> HMAC["HMAC-SHA256 Verifier"] --> HUB
```

## Features

- **Unified Connector Contract:** Pluggable `Connector` base class with sample Slack, CRM, and billing adapters.
- **Idempotent Execution:** Prevents duplicate side effects via persistent `idempotency_key` replay detection.
- **Retry with Exponential Backoff:** Automatically retries transient upstream failures and records attempt counts.
- **Sliding-Window Rate Limiter:** Protects external APIs from burst overload per provider.
- **Signed Webhook Ingestion:** Verifies incoming webhook payloads with constant-time HMAC-SHA256 comparisons.

## Quickstart

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
uvicorn app.main:app --reload
```

API docs: `http://localhost:8000/docs`.

## Testing

```bash
pytest -v
```

## License

MIT — Copyright (c) 2026 Sandeep Dwivedi.
