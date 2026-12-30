"""Third-party connector interface and built-in connector adapters."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any


class Connector(ABC):
    name: str
    supported_actions: tuple[str, ...]

    @abstractmethod
    def execute(self, action: str, payload: dict[str, Any]) -> dict[str, Any]:
        """Execute a normalized action against a third-party API."""


class SlackConnector(Connector):
    name = "slack"
    supported_actions = ("post_message",)

    def execute(self, action: str, payload: dict[str, Any]) -> dict[str, Any]:
        if action != "post_message":
            raise ValueError(f"Unsupported Slack action: {action}")
        return {
            "provider": self.name,
            "delivered": True,
            "channel": payload.get("channel", "#general"),
            "text": str(payload.get("text", "")),
        }


class CRMConnector(Connector):
    name = "crm"
    supported_actions = ("upsert_contact", "create_deal")

    def execute(self, action: str, payload: dict[str, Any]) -> dict[str, Any]:
        if action == "upsert_contact":
            email = payload.get("email")
            if not email:
                raise ValueError("CRM upsert_contact requires 'email'.")
            return {"provider": self.name, "action": action, "contact_id": f"ct_{abs(hash(email)) % 100000}", "email": email}
        if action == "create_deal":
            return {"provider": self.name, "action": action, "deal_title": payload.get("title", "Untitled"), "stage": "new"}
        raise ValueError(f"Unsupported CRM action: {action}")


class BillingConnector(Connector):
    name = "billing"
    supported_actions = ("record_usage",)

    def execute(self, action: str, payload: dict[str, Any]) -> dict[str, Any]:
        if action != "record_usage":
            raise ValueError(f"Unsupported billing action: {action}")
        units = int(payload.get("units", 0))
        if units < 0:
            raise ValueError("Usage units must be non-negative.")
        return {"provider": self.name, "meter": payload.get("meter", "api_calls"), "units": units}


def build_default_registry() -> dict[str, Connector]:
    connectors: list[Connector] = [SlackConnector(), CRMConnector(), BillingConnector()]
    return {c.name: c for c in connectors}
