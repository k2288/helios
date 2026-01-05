-- Ledger Service Schema

-- Accounts Table: Identity and Type
CREATE TABLE accounts (
    tenant_id UUID NOT NULL,
    id UUID NOT NULL,
    user_id UUID NOT NULL,
    currency VARCHAR(10) NOT NULL,
    type VARCHAR(10) NOT NULL, -- 'AVL', 'LCK', 'HOT', 'COLD'
    created_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (tenant_id, id),
    UNIQUE (tenant_id, user_id, currency, type)
);

-- Balances Table: HOT optimizations for high-frequency updates
CREATE TABLE balances (
    tenant_id UUID NOT NULL,
    account_id UUID NOT NULL,
    balance NUMERIC(36, 0) NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 0,
    last_transaction_id UUID NOT NULL,
    PRIMARY KEY (tenant_id, account_id)
) WITH (fillfactor = 70);

-- Ledger Transactions: The Header
-- Partitioned by Creation Time (e.g., Monthly)
CREATE TABLE ledger_transactions (
    tenant_id UUID NOT NULL,
    id UUID NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL,
    type VARCHAR(20) NOT NULL, -- 'RESERVE', 'TRADE', 'DEPOSIT', 'WITHDRAW'
    status VARCHAR(20) NOT NULL, -- 'POSTED', 'REJECTED'
    created_at TIMESTAMPTZ NOT NULL,
    metadata JSONB,
    PRIMARY KEY (tenant_id, created_at, id),
    UNIQUE (tenant_id, idempotency_key, created_at) -- Includes partition key for local index
) PARTITION BY RANGE (created_at);

-- Ledger Entries: The Detail Lines
-- Partitioned by Creation Time
CREATE TABLE ledger_entries (
    tenant_id UUID NOT NULL,
    transaction_id UUID NOT NULL,
    account_id UUID NOT NULL,
    amount NUMERIC(36, 0) NOT NULL, -- Signed (+Debit/-Credit)
    sequence BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, created_at, transaction_id, sequence)
) PARTITION BY RANGE (created_at);

-- Initial Partitions (Example for 2025/2026)
CREATE TABLE ledger_transactions_y2025m12 PARTITION OF ledger_transactions
    FOR VALUES FROM ('2025-12-01') TO ('2026-01-01');
CREATE TABLE ledger_transactions_y2026m01 PARTITION OF ledger_transactions
    FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');

CREATE TABLE ledger_entries_y2025m12 PARTITION OF ledger_entries
    FOR VALUES FROM ('2025-12-01') TO ('2026-01-01');
CREATE TABLE ledger_entries_y2026m01 PARTITION OF ledger_entries
    FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');

-- Indexes
CREATE INDEX idx_balances_tenant_user ON accounts (tenant_id, user_id);
CREATE INDEX idx_ledger_entries_account ON ledger_entries (tenant_id, account_id, created_at);
