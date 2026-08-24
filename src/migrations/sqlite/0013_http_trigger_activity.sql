CREATE TABLE activity_history_boundary (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    started_at TIMESTAMP_MICROS NOT NULL
);

INSERT INTO activity_history_boundary (singleton, started_at)
VALUES (1, CAST((julianday('now') - 2440587.5) * 86400000000 AS INTEGER));

CREATE TABLE activity_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id UUID NOT NULL UNIQUE,
    received_at TIMESTAMP_MICROS NOT NULL,
    transport ENUM NOT NULL CHECK (transport IN ('Http')),
    workflow_id UUID,
    trigger_name TEXT,
    idempotency_key TEXT,
    state ENUM NOT NULL CHECK (state IN ('Received', 'Translating', 'Settled')),
    result ENUM CHECK (result IN ('Translated', 'Unmatched', 'PartiallyTranslated', 'Rejected')),
    rejection_reason ENUM CHECK (rejection_reason IN ('WorkflowNotFound', 'InputValidation', 'CaptureExtraction')),
    payload_availability ENUM NOT NULL CHECK (payload_availability IN ('Available', 'Unavailable')),
    CHECK ((state = 'Settled') = (result IS NOT NULL)),
    CHECK ((result = 'Rejected') = (rejection_reason IS NOT NULL))
);

CREATE INDEX activity_events_newest_idx ON activity_events (seq DESC);

CREATE TABLE activity_signals (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    signal_id UUID NOT NULL UNIQUE,
    event_id UUID REFERENCES activity_events(event_id) ON DELETE RESTRICT,
    minted_at TIMESTAMP_MICROS NOT NULL,
    variant ENUM NOT NULL CHECK (variant IN ('Trigger')),
    source_kind ENUM NOT NULL CHECK (source_kind IN ('ExternalEvent')),
    state ENUM NOT NULL CHECK (state IN ('Minted', 'Dispatching', 'Settled')),
    result ENUM CHECK (result IN ('Applied', 'NoEffect', 'PartiallyApplied', 'Failed')),
    expected_effect_count INTEGER,
    applied_effect_count INTEGER NOT NULL DEFAULT 0 CHECK (applied_effect_count >= 0),
    CHECK ((state = 'Settled') = (result IS NOT NULL)),
    CHECK ((source_kind = 'ExternalEvent') = (event_id IS NOT NULL))
);

CREATE INDEX activity_signals_newest_idx ON activity_signals (seq DESC);
CREATE INDEX activity_signals_event_idx ON activity_signals (event_id);

CREATE TABLE activity_signal_effects (
    signal_id UUID NOT NULL REFERENCES activity_signals(signal_id) ON DELETE CASCADE,
    workflow_instance_id UUID NOT NULL,
    server_event_id UUID,
    observed_at TIMESTAMP_MICROS NOT NULL,
    PRIMARY KEY (signal_id, workflow_instance_id)
);

CREATE INDEX activity_signal_effects_workflow_idx
    ON activity_signal_effects (workflow_instance_id);
CREATE INDEX activity_signal_effects_server_event_idx
    ON activity_signal_effects (server_event_id)
    WHERE server_event_id IS NOT NULL;
