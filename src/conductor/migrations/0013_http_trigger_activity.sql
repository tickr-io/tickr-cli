CREATE TABLE activity_history_boundary (
    singleton BIGINT PRIMARY KEY CHECK (singleton = 1),
    started_at TIMESTAMPTZ NOT NULL
);

INSERT INTO activity_history_boundary (singleton, started_at)
VALUES (1, clock_timestamp());

CREATE TABLE activity_events (
    seq BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    received_at TIMESTAMPTZ NOT NULL,
    transport TEXT NOT NULL CHECK (transport IN ('Http')),
    workflow_id UUID,
    trigger_name TEXT,
    idempotency_key TEXT,
    state TEXT NOT NULL CHECK (state IN ('Received', 'Translating', 'Settled')),
    result TEXT CHECK (result IN ('Translated', 'Unmatched', 'PartiallyTranslated', 'Rejected')),
    rejection_reason TEXT CHECK (rejection_reason IN ('WorkflowNotFound', 'InputValidation', 'CaptureExtraction')),
    payload_availability TEXT NOT NULL CHECK (payload_availability IN ('Available', 'Unavailable')),
    CHECK ((state = 'Settled') = (result IS NOT NULL)),
    CHECK ((result = 'Rejected') = (rejection_reason IS NOT NULL))
);

CREATE INDEX activity_events_newest_idx ON activity_events (seq DESC);

CREATE TABLE activity_signals (
    seq BIGSERIAL PRIMARY KEY,
    signal_id UUID NOT NULL UNIQUE,
    event_id UUID REFERENCES activity_events(event_id) ON DELETE RESTRICT,
    minted_at TIMESTAMPTZ NOT NULL,
    variant TEXT NOT NULL CHECK (variant IN ('Trigger')),
    source_kind TEXT NOT NULL CHECK (source_kind IN ('ExternalEvent')),
    state TEXT NOT NULL CHECK (state IN ('Minted', 'Dispatching', 'Settled')),
    result TEXT CHECK (result IN ('Applied', 'NoEffect', 'PartiallyApplied', 'Failed')),
    expected_effect_count BIGINT,
    applied_effect_count BIGINT NOT NULL DEFAULT 0 CHECK (applied_effect_count >= 0),
    CHECK ((state = 'Settled') = (result IS NOT NULL)),
    CHECK ((source_kind = 'ExternalEvent') = (event_id IS NOT NULL))
);

CREATE INDEX activity_signals_newest_idx ON activity_signals (seq DESC);
CREATE INDEX activity_signals_event_idx ON activity_signals (event_id);

CREATE TABLE activity_signal_effects (
    signal_id UUID NOT NULL REFERENCES activity_signals(signal_id) ON DELETE CASCADE,
    workflow_instance_id UUID NOT NULL,
    server_event_id UUID,
    observed_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (signal_id, workflow_instance_id)
);

CREATE INDEX activity_signal_effects_workflow_idx
    ON activity_signal_effects (workflow_instance_id);
CREATE INDEX activity_signal_effects_server_event_idx
    ON activity_signal_effects (server_event_id)
    WHERE server_event_id IS NOT NULL;
