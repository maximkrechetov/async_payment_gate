# Statuses

Payment: pending → succeeded or failed. A business decline or the final gateway outage can yield failed. Infrastructure retry exhaustion leaves the payment status intact. No cancellation or refund transition is implemented. Webhook: pending → delivered or failed on the normal delivery path and may remain pending after gateway exhaustion or interruption. Outbox: pending → published. Failure keeps it pending and defers availability. A terminal payment redelivery skips processing after a locked read.

Evidence: `app/db/models.py`, `app/services/processing.py`, `app/outbox_worker.py`.
