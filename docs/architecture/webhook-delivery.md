# Webhook delivery

After a normal gateway outcome, POST to the payment webhook URL. Payload: payment_id, status, amount, currency, idempotency_key, processed_at. JSON-mode model serialization followed by compact JSON (`ensure_ascii=False`, separators comma/colon) is encoded to bytes. HMAC-SHA256 signs those exact bytes with the configured secret. Headers: Content-Type application/json, X-Payment-Id, X-Signature `sha256=<hex>`.

HTTPX `raise_for_status` determines success; HTTPError triggers retry. Default three total attempts, delays 1 and 2 seconds, timeout setting 5 seconds. Delivery status and attempts are committed separately from payment status. Failed delivery does not undo payment. Duplicate notifications are possible; durable recovery is not implemented. Exhausted technical processing failure does not send a webhook. URL syntax validation is not SSRF protection.

Evidence: `app/services/webhook.py`, `app/services/processing.py`, `app/schemas/events.py`. Tests: `test_webhook_signature`, `test_webhook_retries_then_delivers`, `test_webhook_failure_does_not_rollback_payment` in `tests/test_payments_db.py`.
