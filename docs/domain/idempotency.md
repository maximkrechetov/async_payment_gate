# Idempotency

POST requires Idempotency-Key of length 1–255. A unique database key prevents duplicate payment rows. On IntegrityError the service rolls back and looks up the key; if no row exists it re-raises. A valid replay returns 202, the original ID and current status, with X-Idempotent-Replay: true. A different valid body is not compared with the original. The registered 409 handler is not used by this creation path. Key scope is global, not per tenant.

Consumer idempotency is weaker: sequential terminal redelivery skips gateway and webhook, but simultaneous pending reads can both call the emulator. Outbox and webhook may duplicate external effects. Do not equate HTTP idempotency with exactly-once processing.

Evidence: `app/services/payments.py`, `app/db/models.py`, `app/main.py`, `app/services/processing.py`. Tests: `test_concurrent_same_key_creates_one_payment`, `test_replay_returns_current_status`, `test_consumer_is_idempotent`.
