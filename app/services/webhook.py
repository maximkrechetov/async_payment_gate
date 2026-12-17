import hashlib
import hmac
import json
from dataclasses import dataclass
from typing import Protocol

import httpx

from app.core.config import WebhookSettings
from app.db.models import WebhookOutcome
from app.repositories.webhook_deliveries import WebhookRequest
from app.services.webhook_destination import PolicyRejected, ResolutionFailure


@dataclass(slots=True)
class DeliveryResult:
    outcome: WebhookOutcome
    error: str | None = None


class SignedPost(Protocol):
    async def __call__(self, url: str, *, content: bytes, headers: dict[str, str]) -> httpx.Response: ...


class WebhookNotifier:
    def __init__(self, sender: SignedPost, cfg: WebhookSettings) -> None:
        self._sender = sender
        self._cfg = cfg

    async def send(self, request: WebhookRequest) -> DeliveryResult:
        payload = request.payload
        body = json.dumps(payload.model_dump(mode="json"), ensure_ascii=False, separators=(",", ":")).encode()
        signature = hmac.new(self._cfg.secret.encode(), body, hashlib.sha256).hexdigest()
        headers = {
            "Content-Type": "application/json",
            "X-Signature": f"sha256={signature}",
            "X-Payment-Id": str(payload.payment_id),
        }

        try:
            response = await self._sender(request.url, content=body, headers=headers)
            response.raise_for_status()
        except PolicyRejected:
            return DeliveryResult(WebhookOutcome.POLICY_REJECTED, "destination_blocked")
        except ResolutionFailure as exc:
            outcome = WebhookOutcome.RESOLUTION_FAILED if exc.permanent else WebhookOutcome.UNSUCCESSFUL
            return DeliveryResult(outcome, exc.code)
        except httpx.HTTPStatusError as exc:
            return DeliveryResult(WebhookOutcome.UNSUCCESSFUL, f"http_status_{exc.response.status_code}")
        except httpx.HTTPError:
            return DeliveryResult(WebhookOutcome.UNKNOWN, "http_transport_error")
        return DeliveryResult(WebhookOutcome.SUCCESS)
