CREATE TABLE accounts (
    id uuid PRIMARY KEY,
    owner varchar(64) NOT NULL,
    opening_balance bigint NOT NULL DEFAULT 0 CHECK (opening_balance >= 0),
    balance bigint NOT NULL DEFAULT 0 CHECK (balance >= 0),
    version bigint NOT NULL DEFAULT 0
);

CREATE TABLE transfers (
    id uuid PRIMARY KEY,
    actor varchar(64) NOT NULL,
    request_key varchar(100) NOT NULL,
    request_hash char(64) NOT NULL,
    source uuid NOT NULL REFERENCES accounts,
    destination uuid NOT NULL REFERENCES accounts,
    amount bigint NOT NULL CHECK (amount > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (source <> destination),
    UNIQUE (actor, request_key)
);
CREATE INDEX debit_history ON transfers (source, created_at DESC, id DESC);
CREATE INDEX credit_history ON transfers (destination, created_at DESC, id DESC);

-- Both postings derive from one journal record, so an unpaired leg cannot exist.
CREATE VIEW entries AS
    SELECT id AS transfer_id, source AS account_id, destination AS counterparty,
           -amount AS delta, created_at FROM transfers
    UNION ALL
    SELECT id, destination, source, amount, created_at FROM transfers;

CREATE TABLE outbox (
    transfer_id uuid PRIMARY KEY REFERENCES transfers,
    next_attempt timestamptz NOT NULL DEFAULT now(),
    attempts int NOT NULL DEFAULT 0,
    published_at timestamptz
);
CREATE INDEX pending_events ON outbox (next_attempt) WHERE published_at IS NULL;

CREATE TABLE receipts (
    transfer_id uuid PRIMARY KEY REFERENCES transfers,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
