-- ferroledger initial schema.
--
-- accounts.balance_cents is a materialized value, kept in lockstep with the
-- transactions log inside every transaction that mutates it (see occ.rs).
-- transactions is the append-only audit trail / source of truth; the two are
-- proven to never diverge by the conservation + log-replay stress test
-- (crates/ferroledger-server/tests/stress_conservation.rs).

CREATE TABLE accounts (
    id            BIGSERIAL PRIMARY KEY,
    name          TEXT NOT NULL UNIQUE,
    balance_cents BIGINT NOT NULL DEFAULT 0 CHECK (balance_cents >= 0),
    version       BIGINT NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE transactions (
    id                          BIGSERIAL PRIMARY KEY,
    idempotency_key             UUID NOT NULL UNIQUE,
    kind                        TEXT NOT NULL CHECK (kind IN ('deposit', 'withdrawal', 'transfer')),
    from_account_id             BIGINT REFERENCES accounts(id),
    to_account_id               BIGINT REFERENCES accounts(id),
    amount_cents                BIGINT NOT NULL CHECK (amount_cents > 0),
    from_account_balance_after  BIGINT,
    to_account_balance_after    BIGINT,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (
        (kind = 'deposit'    AND from_account_id IS NULL     AND to_account_id IS NOT NULL) OR
        (kind = 'withdrawal' AND from_account_id IS NOT NULL AND to_account_id IS NULL)     OR
        (kind = 'transfer'   AND from_account_id IS NOT NULL AND to_account_id IS NOT NULL)
    )
);
CREATE INDEX idx_transactions_from ON transactions (from_account_id, id DESC);
CREATE INDEX idx_transactions_to   ON transactions (to_account_id, id DESC);

-- Enforced, not just conventional: reject any attempt to mutate the append-only log.
CREATE OR REPLACE FUNCTION reject_transaction_mutation() RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'transactions is append-only: % not permitted', TG_OP;
END;
$$ LANGUAGE plpgsql;
CREATE TRIGGER transactions_no_update BEFORE UPDATE ON transactions
    FOR EACH ROW EXECUTE FUNCTION reject_transaction_mutation();
CREATE TRIGGER transactions_no_delete BEFORE DELETE ON transactions
    FOR EACH ROW EXECUTE FUNCTION reject_transaction_mutation();
