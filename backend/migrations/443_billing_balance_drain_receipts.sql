-- Post-commit work only. The source settlement was already debited and deleted.
CREATE TABLE billing_balance_drain_receipts (
    settlement_id BIGINT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    api_key_id BIGINT NOT NULL,
    request_id TEXT NOT NULL,
    balance_before NUMERIC NOT NULL,
    balance_after NUMERIC NOT NULL,
    amount NUMERIC NOT NULL,
    notify_user BOOLEAN NOT NULL,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
