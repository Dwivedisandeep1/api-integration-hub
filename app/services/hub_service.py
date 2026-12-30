"""SQLite-backed integration hub service with idempotency, retries, rate limiting, and webhook ingestion."""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator

from app.connectors.registry import Connector, build_default_registry
from app.services.resilience import SlidingWindowRateLimiter, run_with_retry, verify_webhook_signature


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class IntegrationHubService:
    def __init__(
        self,
        db_path: str = "data/integration_hub.db",
        connectors: dict[str, Connector] | None = None,
        rate_limiter: SlidingWindowRateLimiter | None = None,
    ) -> None:
        self.db_path = db_path
        if db_path != ":memory:":
            parent = os.path.dirname(db_path)
            if parent:
                os.makedirs(parent, exist_ok=True)
        self._conn: sqlite3.Connection | None = None
        if db_path == ":memory:":
            self._conn = sqlite3.connect(":memory:", check_same_thread=False)
            self._conn.row_factory = sqlite3.Row
        self.connectors = connectors or build_default_registry()
        self.rate_limiter = rate_limiter or SlidingWindowRateLimiter(max_requests=60, window_seconds=60.0)
        self._init_schema()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        if self._conn is not None:
            yield self._conn
            self._conn.commit()
            return
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS integration_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    provider TEXT NOT NULL,
                    action TEXT NOT NULL,
                    idempotency_key TEXT UNIQUE,
                    attempts INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    request_json TEXT NOT NULL,
                    response_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS webhook_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source TEXT NOT NULL,
                    signature_valid INTEGER NOT NULL,
                    payload_json TEXT NOT NULL,
                    received_at TEXT NOT NULL
                );
                """
            )

    def list_connectors(self) -> list[dict[str, Any]]:
        return [
            {"name": c.name, "supported_actions": list(c.supported_actions)}
            for c in self.connectors.values()
        ]

    def invoke(
        self,
        *,
        provider: str,
        action: str,
        payload: dict[str, Any],
        idempotency_key: str | None = None,
        max_attempts: int = 3,
    ) -> dict[str, Any]:
        if idempotency_key:
            with self._connect() as conn:
                existing = conn.execute(
                    "SELECT * FROM integration_logs WHERE idempotency_key = ?",
                    (idempotency_key,),
                ).fetchone()
                if existing:
                    return {
                        "id": existing["id"],
                        "provider": existing["provider"],
                        "action": existing["action"],
                        "attempts": existing["attempts"],
                        "replayed": True,
                        "status": existing["status"],
                        "response": json.loads(existing["response_json"]),
                    }

        connector = self.connectors.get(provider)
        if connector is None:
            raise KeyError(f"Unknown connector provider: {provider}")

        self.rate_limiter.check(provider)
        result, attempts = run_with_retry(
            lambda: connector.execute(action, payload),
            max_attempts=max_attempts,
            base_delay_seconds=0.01,
        )
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO integration_logs (
                    provider, action, idempotency_key, attempts, status,
                    request_json, response_json, created_at
                ) VALUES (?, ?, ?, ?, 'succeeded', ?, ?, ?)
                """,
                (provider, action, idempotency_key, attempts, json.dumps(payload), json.dumps(result), utc_now()),
            )
            log_id = int(cur.lastrowid)
        return {
            "id": log_id,
            "provider": provider,
            "action": action,
            "attempts": attempts,
            "replayed": False,
            "status": "succeeded",
            "response": result,
        }

    def ingest_webhook(
        self,
        *,
        source: str,
        raw_body: bytes,
        secret: str,
        signature: str,
    ) -> dict[str, Any]:
        valid = verify_webhook_signature(secret, raw_body, signature)
        parsed = json.loads(raw_body.decode("utf-8"))
        with self._connect() as conn:
            cur = conn.execute(
                "INSERT INTO webhook_events (source, signature_valid, payload_json, received_at) VALUES (?, ?, ?, ?)",
                (source, int(valid), json.dumps(parsed), utc_now()),
            )
            event_id = int(cur.lastrowid)
        return {"id": event_id, "source": source, "signature_valid": valid}

    def list_logs(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM integration_logs ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [
            {
                **dict(r),
                "request": json.loads(r["request_json"]),
                "response": json.loads(r["response_json"]),
            }
            for r in rows
        ]
