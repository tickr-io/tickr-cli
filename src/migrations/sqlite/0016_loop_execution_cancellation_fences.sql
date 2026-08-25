ALTER TABLE local_task_dispatches
    ADD COLUMN execution_coordinate TEXT NOT NULL DEFAULT '';

DROP INDEX local_task_dispatches_task_identity;
CREATE UNIQUE INDEX local_task_dispatches_task_execution_identity
    ON local_task_dispatches (
        task_instance_id,
        workflow_instance_id,
        execution_coordinate
    )
    WHERE task_instance_id IS NOT NULL AND workflow_instance_id IS NOT NULL;

ALTER TABLE local_task_cancellation_ack_outbox
    RENAME TO local_task_cancellation_ack_outbox_before_execution_fence;
ALTER TABLE local_task_cancellation_fences
    RENAME TO local_task_cancellation_fences_before_execution_fence;

CREATE TABLE local_task_cancellation_fences (
    acknowledgement_identity TEXT PRIMARY KEY,
    task_instance_id TEXT NOT NULL,
    workflow_instance_id TEXT NOT NULL,
    execution_coordinate TEXT NOT NULL DEFAULT '',
    dispatch_key TEXT,
    pickup_generation INTEGER CHECK (pickup_generation > 0),
    owner TEXT,
    committed_at TIMESTAMP_MICROS NOT NULL,
    owner_notified_at TIMESTAMP_MICROS,
    reconciliation TEXT CHECK (reconciliation IN ('killed', 'already-exited', 'no-process')),
    settled_at TIMESTAMP_MICROS,
    UNIQUE (task_instance_id, workflow_instance_id, execution_coordinate),
    FOREIGN KEY (dispatch_key) REFERENCES local_task_dispatches(dispatch_key) ON DELETE CASCADE,
    CHECK ((dispatch_key IS NULL AND pickup_generation IS NULL AND owner IS NULL)
        OR (dispatch_key IS NOT NULL AND pickup_generation IS NOT NULL)),
    CHECK ((reconciliation IS NULL AND settled_at IS NULL)
        OR (reconciliation IS NOT NULL AND settled_at IS NOT NULL))
);

INSERT INTO local_task_cancellation_fences (
    acknowledgement_identity,
    task_instance_id,
    workflow_instance_id,
    execution_coordinate,
    dispatch_key,
    pickup_generation,
    owner,
    committed_at,
    owner_notified_at,
    reconciliation,
    settled_at
)
SELECT
    acknowledgement_identity,
    task_instance_id,
    workflow_instance_id,
    '',
    dispatch_key,
    pickup_generation,
    owner,
    committed_at,
    owner_notified_at,
    reconciliation,
    settled_at
FROM local_task_cancellation_fences_before_execution_fence;

CREATE TABLE local_task_cancellation_ack_outbox (
    acknowledgement_identity TEXT PRIMARY KEY,
    acknowledgement JSON NOT NULL CHECK (json_valid(acknowledgement)),
    staged_at TIMESTAMP_MICROS NOT NULL,
    forwarded_at TIMESTAMP_MICROS,
    FOREIGN KEY (acknowledgement_identity)
        REFERENCES local_task_cancellation_fences(acknowledgement_identity) ON DELETE CASCADE
);

INSERT INTO local_task_cancellation_ack_outbox
SELECT * FROM local_task_cancellation_ack_outbox_before_execution_fence;

DROP TABLE local_task_cancellation_ack_outbox_before_execution_fence;
DROP TABLE local_task_cancellation_fences_before_execution_fence;
