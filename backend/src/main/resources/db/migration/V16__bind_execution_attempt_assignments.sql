
ALTER TABLE execution_attempts
    ADD COLUMN assignment_event_id UUID;

ALTER TABLE execution_attempts
    ADD CONSTRAINT fk_execution_attempt_assignment
    FOREIGN KEY (assignment_event_id)
    REFERENCES worker_assignment_inbox(event_id)
    ON DELETE RESTRICT;

ALTER TABLE execution_attempts
    ADD CONSTRAINT uq_execution_attempt_assignment
    UNIQUE (assignment_event_id);

COMMENT ON COLUMN execution_attempts.assignment_event_id IS
    'Exact durable assignment event that established this execution ownership generation';
