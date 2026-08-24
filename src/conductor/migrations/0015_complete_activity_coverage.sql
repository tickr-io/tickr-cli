ALTER TABLE activity_events DROP CONSTRAINT activity_events_transport_check;
ALTER TABLE activity_events ADD CONSTRAINT activity_events_transport_check
    CHECK (transport IN ('Http', 'Nats', 'Redis'));

ALTER TABLE activity_events DROP CONSTRAINT activity_events_rejection_reason_check;
ALTER TABLE activity_events ADD CONSTRAINT activity_events_rejection_reason_check
    CHECK (rejection_reason IN ('WorkflowNotFound', 'InputValidation', 'CaptureExtraction', 'TranslationRejected'));

ALTER TABLE activity_signals DROP CONSTRAINT activity_signals_variant_check;
ALTER TABLE activity_signals ADD CONSTRAINT activity_signals_variant_check
    CHECK (variant IN ('Trigger', 'Wakeup', 'Cancel', 'Resume'));

ALTER TABLE activity_signals DROP CONSTRAINT activity_signals_source_kind_check;
ALTER TABLE activity_signals ADD CONSTRAINT activity_signals_source_kind_check
    CHECK (source_kind IN ('ExternalEvent', 'OperatorCommand', 'Internal'));

ALTER TABLE activity_signal_effects DROP CONSTRAINT activity_signal_effects_pkey;
ALTER TABLE activity_signal_effects ALTER COLUMN workflow_instance_id DROP NOT NULL;
ALTER TABLE activity_signal_effects
    ADD COLUMN effect_key TEXT,
    ADD COLUMN kind TEXT,
    ADD COLUMN target_kind TEXT,
    ADD COLUMN target_id UUID,
    ADD COLUMN workflow_id UUID,
    ADD COLUMN edge_id UUID,
    ADD COLUMN server_event_occurred_at TIMESTAMPTZ,
    ADD COLUMN authoritative_evidence_count BIGINT;

UPDATE activity_signal_effects e
SET effect_key = 'legacy-trigger:' || a.workflow_id::text,
    kind = 'Trigger',
    target_kind = 'Workflow',
    target_id = a.workflow_id,
    workflow_id = a.workflow_id,
    server_event_occurred_at = CASE WHEN e.server_event_id IS NULL THEN NULL ELSE COALESCE((SELECT ts FROM events WHERE id = e.server_event_id), e.observed_at) END,
    authoritative_evidence_count = CASE WHEN e.server_event_id IS NULL THEN NULL ELSE 1 END
FROM activity_signals s
JOIN activity_events a ON a.event_id = s.event_id
WHERE s.signal_id = e.signal_id;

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
    'legacy-trigger:' || a.workflow_id::text,
    'Trigger',
    'Workflow',
    a.workflow_id,
    a.workflow_id,
    NULL,
    NULL,
    NULL,
    NULL,
    NULL,
    s.minted_at
FROM activity_signals s
JOIN activity_events a ON a.event_id = s.event_id
WHERE NOT EXISTS (
    SELECT 1 FROM activity_signal_effects e WHERE e.signal_id = s.signal_id
);

ALTER TABLE activity_signal_effects
    ALTER COLUMN effect_key SET NOT NULL,
    ALTER COLUMN kind SET NOT NULL,
    ADD CONSTRAINT activity_signal_effects_pkey PRIMARY KEY (signal_id, effect_key),
    ADD CONSTRAINT activity_signal_effects_kind_check
        CHECK (kind IN ('Trigger', 'GateOutcome', 'Cancel', 'ReplayTrigger', 'ReplayResume')),
    ADD CONSTRAINT activity_signal_effects_target_kind_check
        CHECK (target_kind IN ('Workflow', 'WorkflowInstance', 'Edge', 'ByTag', 'ReplayRun')),
    ADD CONSTRAINT activity_signal_effects_evidence_count_check
        CHECK (authoritative_evidence_count >= 0),
    ADD CONSTRAINT activity_signal_effects_server_event_occurrence_check
        CHECK ((server_event_id IS NULL) = (server_event_occurred_at IS NULL));

CREATE INDEX activity_events_filter_idx
    ON activity_events (received_at, transport, state, result, seq DESC);
CREATE INDEX activity_signals_filter_idx
    ON activity_signals (minted_at, variant, source_kind, state, result, seq DESC);
