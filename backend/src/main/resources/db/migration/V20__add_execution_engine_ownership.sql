ALTER TABLE job_executions

    ADD COLUMN execution_engine VARCHAR(20),

    ADD CONSTRAINT chk_job_executions_engine

        CHECK (
            execution_engine IS NULL
            OR execution_engine IN (
                'LOCAL',
                'DISTRIBUTED'
            )
        );


-- Classify historical executions only when ownership
-- can be established from existing durable evidence.

WITH ownership_evidence AS (

    SELECT

        e.id,

        EXISTS (

            SELECT 1

            FROM execution_attempts a

            WHERE a.execution_id = e.id

        ) AS distributed_evidence,

        EXISTS (

            SELECT 1

            FROM audit_logs audit

            WHERE audit.resource_type = 'EXECUTION'

              AND audit.resource_id =
                  e.execution_id::text

              AND audit.actor_type = 'SYSTEM'

              AND audit.actor_identifier =
                  'taskmesh-local-executor'

              AND audit.action =
                  'EXECUTION_STARTED'

              AND audit.outcome = 'SUCCESS'

        ) AS local_evidence

    FROM job_executions e

    WHERE e.attempt_count > 0
)

UPDATE job_executions e

SET execution_engine = CASE

    WHEN evidence.distributed_evidence
         AND NOT evidence.local_evidence

        THEN 'DISTRIBUTED'

    WHEN evidence.local_evidence
         AND NOT evidence.distributed_evidence

        THEN 'LOCAL'

    ELSE NULL

END

FROM ownership_evidence evidence

WHERE e.id = evidence.id;


COMMENT ON COLUMN job_executions.execution_engine IS

    'Durable execution engine ownership. NULL indicates '
    'unassigned or unresolved legacy ownership.';
