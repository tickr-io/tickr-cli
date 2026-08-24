ALTER TABLE activity_signal_effects RENAME TO activity_signal_effects_v13;
ALTER TABLE activity_signals RENAME TO activity_signals_v13;
ALTER TABLE activity_events RENAME TO activity_events_v13;

CREATE TABLE activity_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id UUID NOT NULL UNIQUE,
    received_at TIMESTAMP_MICROS NOT NULL,
    transport ENUM NOT NULL CHECK (transport IN ('Http', 'Nats', 'Redis')),
    workflow_id UUID,
    trigger_name TEXT,
    idempotency_key TEXT,
    state ENUM NOT NULL CHECK (state IN ('Received', 'Translating', 'Settled')),
    result ENUM CHECK (result IN ('Translated', 'Unmatched', 'PartiallyTranslated', 'Rejected')),
    rejection_reason ENUM CHECK (rejection_reason IN ('WorkflowNotFound', 'InputValidation', 'CaptureExtraction', 'TranslationRejected')),
    payload_availability ENUM NOT NULL CHECK (payload_availability IN ('Available', 'Unavailable')),
    CHECK ((state = 'Settled') = (result IS NOT NULL)),
    CHECK ((result = 'Rejected') = (rejection_reason IS NOT NULL))
);

CREATE TABLE activity_signals (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    signal_id UUID NOT NULL UNIQUE,
    event_id UUID REFERENCES activity_events(event_id) ON DELETE RESTRICT,
    minted_at TIMESTAMP_MICROS NOT NULL,
    variant ENUM NOT NULL CHECK (variant IN ('Trigger', 'Wakeup', 'Cancel', 'Resume')),
    source_kind ENUM NOT NULL CHECK (source_kind IN ('ExternalEvent', 'OperatorCommand', 'Internal')),
    state ENUM NOT NULL CHECK (state IN ('Minted', 'Dispatching', 'Settled')),
    result ENUM CHECK (result IN ('Applied', 'NoEffect', 'PartiallyApplied', 'Failed')),
    expected_effect_count INTEGER,
    applied_effect_count INTEGER NOT NULL DEFAULT 0 CHECK (applied_effect_count >= 0),
    CHECK ((state = 'Settled') = (result IS NOT NULL)),
    CHECK ((source_kind = 'ExternalEvent') = (event_id IS NOT NULL))
);

CREATE TABLE activity_signal_effects (
    signal_id UUID NOT NULL REFERENCES activity_signals(signal_id) ON DELETE CASCADE,
    effect_key TEXT NOT NULL,
    kind ENUM NOT NULL CHECK (kind IN ('Trigger', 'GateOutcome', 'Cancel', 'ReplayTrigger', 'ReplayResume')),
    target_kind ENUM CHECK (target_kind IN ('Workflow', 'WorkflowInstance', 'Edge', 'ByTag', 'ReplayRun')),
    target_id UUID,
    workflow_id UUID,
    workflow_instance_id UUID,
    edge_id UUID,
    server_event_id UUID,
    server_event_occurred_at TIMESTAMP_MICROS,
    authoritative_evidence_count INTEGER CHECK (authoritative_evidence_count >= 0),
    observed_at TIMESTAMP_MICROS NOT NULL,
    PRIMARY KEY (signal_id, effect_key),
    CHECK ((server_event_id IS NULL) = (server_event_occurred_at IS NULL))
);

INSERT INTO activity_events SELECT * FROM activity_events_v13;
INSERT INTO activity_signals SELECT * FROM activity_signals_v13;
INSERT INTO activity_signal_effects (
    signal_id,
    effect_key,
    kind,
    target_kind,
    target_id,
    workflow_id,
    workflow_instance_id,
    edge_id,
    server_event_id,
    server_event_occurred_at,
    authoritative_evidence_count,
    observed_at
)
SELECT
    s.signal_id,
    'legacy-trigger:' || a.workflow_id,
    'Trigger',
    'Workflow',
    a.workflow_id,
    a.workflow_id,
    old.workflow_instance_id,
    NULL,
    old.server_event_id,
    CASE WHEN old.server_event_id IS NULL THEN NULL ELSE COALESCE((SELECT ts FROM events WHERE id = old.server_event_id), old.observed_at) END,
    CASE WHEN old.server_event_id IS NULL THEN NULL ELSE 1 END,
    COALESCE(old.observed_at, s.minted_at)
FROM activity_signals_v13 s
JOIN activity_events_v13 a ON a.event_id = s.event_id
LEFT JOIN activity_signal_effects_v13 old ON old.signal_id = s.signal_id;

DROP TABLE activity_signal_effects_v13;
DROP TABLE activity_signals_v13;
DROP TABLE activity_events_v13;

CREATE INDEX activity_events_newest_idx ON activity_events (seq DESC);
CREATE INDEX activity_signals_newest_idx ON activity_signals (seq DESC);
CREATE INDEX activity_signals_event_idx ON activity_signals (event_id);
CREATE INDEX activity_signal_effects_workflow_idx ON activity_signal_effects (workflow_instance_id);
CREATE INDEX activity_signal_effects_server_event_idx ON activity_signal_effects (server_event_id) WHERE server_event_id IS NOT NULL;
CREATE INDEX activity_events_filter_idx ON activity_events (received_at, transport, state, result, seq DESC);
CREATE INDEX activity_signals_filter_idx ON activity_signals (minted_at, variant, source_kind, state, result, seq DESC);
