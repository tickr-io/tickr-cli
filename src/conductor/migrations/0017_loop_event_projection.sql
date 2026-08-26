ALTER TABLE event_context
    DROP CONSTRAINT event_context_category_check;

ALTER TABLE event_context
    ADD CONSTRAINT event_context_category_check
    CHECK (category IN ('Workflow', 'Task', 'Gate', 'Loop'));
