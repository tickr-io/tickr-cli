ALTER TABLE local_task_dispatches
    ADD COLUMN execution_coordinate text NOT NULL DEFAULT '';

DROP INDEX local_task_dispatches_task_identity;
CREATE UNIQUE INDEX local_task_dispatches_task_execution_identity
    ON local_task_dispatches (
        task_instance_id,
        workflow_instance_id,
        execution_coordinate
    )
    WHERE task_instance_id IS NOT NULL AND workflow_instance_id IS NOT NULL;

ALTER TABLE local_task_cancellation_fences
    ADD COLUMN execution_coordinate text NOT NULL DEFAULT '';
DO $$
DECLARE
    existing_unique text;
BEGIN
    SELECT conname
    INTO existing_unique
    FROM pg_constraint
    WHERE conrelid = 'local_task_cancellation_fences'::regclass
      AND contype = 'u';

    IF existing_unique IS NOT NULL THEN
        EXECUTE format(
            'ALTER TABLE local_task_cancellation_fences DROP CONSTRAINT %I',
            existing_unique
        );
    END IF;
END
$$;
ALTER TABLE local_task_cancellation_fences
    ADD CONSTRAINT local_task_cancellation_fences_execution_identity
    UNIQUE (task_instance_id, workflow_instance_id, execution_coordinate);
