import hashlib
import hmac
import json
from dataclasses import dataclass

import httpx

from app.core.config import WebhookSettings
from app.db.models import WebhookOutcome
from app.repositories.webhook_deliveries import WebhookRequest


@dataclass(slots=True)
class DeliveryResult:
    outcome: WebhookOutcome
    error: str | None = None


class WebhookNotifier:
    def __init__(self, client: httpx.AsyncClient, cfg: WebhookSettings) -> None:
        self._client = client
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
            response = await self._client.post(request.url, content=body, headers=headers, follow_redirects=False)
            response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            return DeliveryResult(WebhookOutcome.UNSUCCESSFUL, f"http_status_{exc.response.status_code}")
        except httpx.HTTPError:
            return DeliveryResult(WebhookOutcome.UNKNOWN, "http_transport_error")
        return DeliveryResult(WebhookOutcome.SUCCESS)

    async def aclose(self) -> None:
        await self._client.aclose()
