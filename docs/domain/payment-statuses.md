# Statuses

Payment: pending → succeeded or failed. Business decline and exhausted technical processing can both yield failed. No cancellation or refund transition is implemented. Webhook: pending → delivered or failed on normal delivery path; may remain pending after technical exhaustion or interruption. Outbox: pending → published; failure keeps pending and defers availability. These are separate state dimensions, not one state machine. Terminal payment redelivery skips processing; this is not concurrency-safe exclusion.

Evidence: `app/db/models.py`, `app/services/processing.py`, `app/outbox_worker.py`.
