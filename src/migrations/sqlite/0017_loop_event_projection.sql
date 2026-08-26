CREATE TABLE event_context_with_loop (
    event_id UUID PRIMARY KEY REFERENCES events(id) ON DELETE CASCADE,
    category ENUM NULL CHECK (category IN ('Workflow', 'Task', 'Gate', 'Loop')),
    workflow_id UUID NULL,
    workflow_instance_id UUID NULL,
    task_instance_id UUID NULL,
    edge_id UUID NULL,
    signal_id UUID NULL,
    patch_id UUID NULL
);

INSERT INTO event_context_with_loop (
    event_id,
    category,
    workflow_id,
    workflow_instance_id,
    task_instance_id,
    edge_id,
    signal_id,
    patch_id
)
SELECT
    event_id,
    category,
    workflow_id,
    workflow_instance_id,
    task_instance_id,
    edge_id,
    signal_id,
    patch_id
FROM event_context;

DROP TABLE event_context;
ALTER TABLE event_context_with_loop RENAME TO event_context;

CREATE INDEX event_context_category_idx ON event_context (category, event_id);
CREATE INDEX event_context_workflow_id_idx ON event_context (workflow_id, event_id);
CREATE INDEX event_context_workflow_instance_id_idx ON event_context (workflow_instance_id, event_id);
CREATE INDEX event_context_task_instance_id_idx ON event_context (task_instance_id, event_id);
CREATE INDEX event_context_edge_id_idx ON event_context (edge_id, event_id);
CREATE INDEX event_context_signal_id_idx ON event_context (signal_id, event_id);
CREATE INDEX event_context_patch_id_idx ON event_context (patch_id, event_id);
