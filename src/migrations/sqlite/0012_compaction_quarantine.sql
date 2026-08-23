CREATE TABLE compaction_drain_failures (
    tenant_id UUID NOT NULL,
    workflow_instance_id UUID,
    payload_digest TEXT NOT NULL,
    source TEXT NOT NULL,
    source_reference TEXT NOT NULL,
    failure_class TEXT NOT NULL,
    error_fingerprint TEXT NOT NULL,
    reason TEXT NOT NULL,
    attempts INTEGER NOT NULL CHECK (attempts > 0),
    first_seen_at TIMESTAMP_MICROS NOT NULL,
    last_seen_at TIMESTAMP_MICROS NOT NULL,
    PRIMARY KEY (tenant_id, payload_digest, source, source_reference)
);

CREATE TABLE compaction_quarantine (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL,
    workflow_instance_id UUID,
    payload_digest TEXT NOT NULL,
    payload BLOB NOT NULL,
    source TEXT NOT NULL,
    source_reference TEXT NOT NULL,
    failure_class TEXT NOT NULL,
    error_fingerprint TEXT NOT NULL,
    reason TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 1 CHECK (attempts > 0),
    first_seen_at TIMESTAMP_MICROS NOT NULL,
    last_seen_at TIMESTAMP_MICROS NOT NULL,
    state ENUM NOT NULL CHECK (
        state IN ('quarantined', 'redrive-pending', 'redriving', 'recovered', 'redrive-failed')
    ),
    redrive_key TEXT,
    redrive_id UUID,
    redrive_requested_at TIMESTAMP_MICROS,
    redrive_started_at TIMESTAMP_MICROS,
    redrive_completed_at TIMESTAMP_MICROS,
    redrive_error TEXT,
    CHECK ((redrive_key IS NULL) = (redrive_id IS NULL)),
    CHECK ((redrive_key IS NULL) = (redrive_requested_at IS NULL))
);

CREATE TABLE compaction_quarantine_history (
    id UUID PRIMARY KEY,
    quarantine_id UUID NOT NULL REFERENCES compaction_quarantine(id),
    tenant_id UUID NOT NULL,
    state ENUM NOT NULL CHECK (
        state IN ('quarantined', 'redrive-pending', 'redriving', 'recovered', 'redrive-failed')
    ),
    redrive_id UUID,
    idempotency_key TEXT,
    failure_class TEXT NOT NULL,
    error_fingerprint TEXT NOT NULL,
    reason TEXT NOT NULL,
    attempts INTEGER NOT NULL CHECK (attempts > 0),
    occurred_at TIMESTAMP_MICROS NOT NULL,
    UNIQUE (quarantine_id, idempotency_key, state)
);

CREATE INDEX compaction_quarantine_tenant_state_idx
    ON compaction_quarantine (tenant_id, state, last_seen_at DESC, id DESC);

CREATE INDEX compaction_quarantine_redrive_idx
    ON compaction_quarantine (tenant_id, redrive_requested_at, id)
    WHERE state IN ('redrive-pending', 'redriving');

CREATE INDEX compaction_quarantine_history_entry_idx
    ON compaction_quarantine_history (tenant_id, quarantine_id, occurred_at, id);
