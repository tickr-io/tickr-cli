CREATE TABLE event_context (
    event_id UUID PRIMARY KEY REFERENCES events(id) ON DELETE CASCADE,
    category ENUM NULL CHECK (category IN ('Workflow', 'Task', 'Gate')),
    workflow_id UUID NULL,
    workflow_instance_id UUID NULL,
    task_instance_id UUID NULL,
    edge_id UUID NULL,
    signal_id UUID NULL,
    patch_id UUID NULL
);

CREATE INDEX event_context_category_idx ON event_context (category, event_id);
CREATE INDEX event_context_workflow_id_idx ON event_context (workflow_id, event_id);
CREATE INDEX event_context_workflow_instance_id_idx ON event_context (workflow_instance_id, event_id);
CREATE INDEX event_context_task_instance_id_idx ON event_context (task_instance_id, event_id);
CREATE INDEX event_context_edge_id_idx ON event_context (edge_id, event_id);
CREATE INDEX event_context_signal_id_idx ON event_context (signal_id, event_id);
CREATE INDEX event_context_patch_id_idx ON event_context (patch_id, event_id);

CREATE TABLE event_context_backfill_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    version INTEGER NOT NULL,
    status ENUM NOT NULL CHECK (status IN ('Pending', 'Complete')),
    archived_at TIMESTAMP_MICROS NULL,
    event_id UUID NULL,
    CHECK ((archived_at IS NULL) = (event_id IS NULL))
);

INSERT INTO event_context_backfill_state (singleton, version, status, archived_at, event_id)
SELECT 1, 1, CASE WHEN EXISTS (SELECT 1 FROM events) THEN 'Pending' ELSE 'Complete' END, NULL, NULL;
