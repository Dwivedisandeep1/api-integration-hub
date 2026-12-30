"""FastAPI entrypoint for the API Integration Hub."""

from __future__ import annotations

import os
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Query, Request
from pydantic import BaseModel, Field

from app.services.hub_service import IntegrationHubService
from app.services.resilience import RateLimitExceeded

service = IntegrationHubService(db_path=os.getenv("DATABASE_PATH", "data/integration_hub.db"))
app = FastAPI(
    title="API Integration Hub",
    description="Unified connector gateway with retries, rate limiting, idempotency keys, and signed webhooks.",
    version="1.0.0",
)


class InvokeRequest(BaseModel):
    action: str = Field(..., min_length=2, max_length=100)
    payload: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str | None = Field(default=None, max_length=120)
    max_attempts: int = Field(default=3, ge=1, le=5)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/connectors")
def list_connectors() -> list[dict]:
    return service.list_connectors()


@app.post("/api/connectors/{provider}/invoke")
def invoke_connector(provider: str, body: InvokeRequest) -> dict:
    try:
        return service.invoke(
            provider=provider,
            action=body.action,
            payload=body.payload,
            idempotency_key=body.idempotency_key,
            max_attempts=body.max_attempts,
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except RateLimitExceeded as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/webhooks/{source}")
async def receive_webhook(
    source: str,
    request: Request,
    x_webhook_signature: str = Header(default=""),
) -> dict:
    secret = os.getenv("WEBHOOK_SECRET", "dev-webhook-secret")
    raw_body = await request.body()
    result = service.ingest_webhook(
        source=source,
        raw_body=raw_body,
        secret=secret,
        signature=x_webhook_signature,
    )
    if not result["signature_valid"]:
        raise HTTPException(status_code=401, detail="Invalid webhook signature.")
    return result


@app.get("/api/logs")
def get_logs(limit: int = Query(default=50, ge=1, le=200)) -> list[dict]:
    return service.list_logs(limit=limit)
