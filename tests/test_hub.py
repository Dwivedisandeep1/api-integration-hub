"""Tests for idempotency, retries, rate limiting, and webhook HMAC verification."""

from __future__ import annotations

import json
import pytest

from app.connectors.registry import Connector
from app.services.hub_service import IntegrationHubService
from app.services.resilience import RateLimitExceeded, SlidingWindowRateLimiter, sign_webhook_payload


class FlakyConnector(Connector):
    name = "flaky"
    supported_actions = ("ping",)

    def __init__(self) -> None:
        self.calls = 0

    def execute(self, action: str, payload: dict) -> dict:
        self.calls += 1
        if self.calls < 2:
            raise RuntimeError("Transient upstream 503")
        return {"ok": True, "calls": self.calls}


def test_idempotency_and_retries() -> None:
    flaky = FlakyConnector()
    svc = IntegrationHubService(
        db_path=":memory:",
        connectors={"flaky": flaky},
        rate_limiter=SlidingWindowRateLimiter(max_requests=5, window_seconds=60.0),
    )
    first = svc.invoke(provider="flaky", action="ping", payload={}, idempotency_key="req-001", max_attempts=3)
    assert first["attempts"] == 2
    assert first["replayed"] is False

    replay = svc.invoke(provider="flaky", action="ping", payload={}, idempotency_key="req-001", max_attempts=3)
    assert replay["replayed"] is True
    assert replay["id"] == first["id"]
    assert flaky.calls == 2


def test_rate_limit_and_webhook_signature() -> None:
    svc = IntegrationHubService(
        db_path=":memory:",
        rate_limiter=SlidingWindowRateLimiter(max_requests=1, window_seconds=60.0),
    )
    svc.invoke(provider="slack", action="post_message", payload={"text": "hello"})
    with pytest.raises(RateLimitExceeded):
        svc.invoke(provider="slack", action="post_message", payload={"text": "second"})

    raw = json.dumps({"event": "invoice.paid", "amount": 1200}).encode("utf-8")
    sig = sign_webhook_payload("top-secret", raw)
    ok = svc.ingest_webhook(source="billing", raw_body=raw, secret="top-secret", signature=sig)
    assert ok["signature_valid"] is True
    bad = svc.ingest_webhook(source="billing", raw_body=raw, secret="top-secret", signature="sha256=invalid")
    assert bad["signature_valid"] is False
