-- Distributed Banking Transfer System Schema for CockroachDB (v23.1)
-- Uses UUID primary keys via gen_random_uuid() to distribute writes evenly across Raft ranges.

CREATE DATABASE IF NOT EXISTS bank;
USE bank;

CREATE TABLE IF NOT EXISTS accounts (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_name STRING NOT NULL,
    balance DECIMAL(18, 2) NOT NULL CHECK (balance >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS transactions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key STRING UNIQUE NOT NULL,
    from_account_id UUID NOT NULL REFERENCES accounts(id),
    to_account_id UUID NOT NULL REFERENCES accounts(id),
    amount DECIMAL(18, 2) NOT NULL CHECK (amount > 0),
    status STRING NOT NULL,
    node_id INT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT check_distinct_accounts CHECK (from_account_id <> to_account_id)
);

-- Secondary indexes for distributed query performance
CREATE INDEX IF NOT EXISTS idx_accounts_created_at
    ON accounts (created_at DESC);

CREATE INDEX IF NOT EXISTS idx_transactions_from_account_created
    ON transactions (from_account_id, created_at DESC)
    STORING (to_account_id, amount, status, node_id);

CREATE INDEX IF NOT EXISTS idx_transactions_to_account_created
    ON transactions (to_account_id, created_at DESC)
    STORING (from_account_id, amount, status, node_id);

CREATE INDEX IF NOT EXISTS idx_transactions_created_at
    ON transactions (created_at DESC)
    STORING (from_account_id, to_account_id, amount, status, node_id);

CREATE INDEX IF NOT EXISTS idx_transactions_node_id
    ON transactions (node_id);
