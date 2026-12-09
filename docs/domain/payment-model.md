# Payment model and HTTP contract

Default prefix `/api/v1`; POST `/payments` returns 202 with payment_id, status, created_at; GET `/payments/{payment_id}` returns PaymentRead or 404. Payment routes require X-API-Key; health routes do not. Invalid input returns 422; missing/invalid API key returns 401.

Amount: positive Decimal, max 18 digits and two decimal places, quantized to 0.01; database NUMERIC(18,2). Currency RUB/USD/EUR. Optional description max 500, metadata dictionary, required HTTP(S) webhook URL; extra fields forbidden. PaymentRead includes id, amount, currency, description, metadata, status, idempotency_key, webhook_url, created_at, processed_at, error, webhook_status, webhook_attempts. Decimal JSON values are strings.

Evidence: `app/api/payments.py`, `app/api/security.py`, `app/schemas/payments.py`, `app/db/models.py`, `tests/test_api_payments.py`.
