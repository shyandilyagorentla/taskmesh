package com.taskmesh.backend.execution;

import org.springframework.jdbc.core.JdbcTemplate;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Test-only fixture for authorizing an existing
 * assignment receipt with a corresponding outbox
 * event and durable assignment intent.
 */
final class AssignmentIntentTestFixtures {

    private AssignmentIntentTestFixtures() {}

    static void authorizeReceipt(
            JdbcTemplate jdbc,
            UUID eventId
    ) {

        int inserted = jdbc.update(
                """
                WITH stamp AS MATERIALIZED (
                    SELECT clock_timestamp() AS ts
                ),

                stored_event AS (

                    INSERT INTO outbox_events (
                        event_id,
                        aggregate_type,
                        aggregate_id,
                        event_type,
                        event_version,
                        topic,
                        partition_key,
                        payload,
                        headers,
                        correlation_id,
                        causation_id,
                        occurred_at,
                        status,
                        publish_attempts,
                        max_publish_attempts,
                        next_attempt_at,
                        published_at,
                        kafka_partition,
                        kafka_offset,
                        created_at,
                        updated_at
                    )

                    SELECT
                        s.event_id,
                        'EXECUTION',
                        s.execution_id::text,
                        'EXECUTION_ASSIGNMENT_REQUESTED',
                        1,
                        'taskmesh.assignments.v1',
                        s.execution_id::text,

                        jsonb_build_object(
                            'executionId',
                            s.execution_id::text,

                            'jobId',
                            s.job_id,

                            'workerId',
                            s.worker_id,

                            'workerInstanceId',
                            s.worker_instance_id::text,

                            'jobType',
                            s.job_type,

                            'expectedExecutionVersion',
                            s.expected_execution_version
                        ),

                        '{"producer":"taskmesh-backend"}'::jsonb,

                        s.correlation_id,
                        s.causation_id,
                        s.occurred_at,
                        'PUBLISHED',
                        1,
                        10,
                        stamp.ts,
                        stamp.ts,
                        s.kafka_partition,
                        s.kafka_offset,
                        stamp.ts,
                        stamp.ts

                    FROM worker_assignment_inbox s

                    CROSS JOIN stamp

                    WHERE s.event_id = ?

                    RETURNING event_id
                )

                INSERT INTO execution_assignment_intents (
                    event_id,
                    execution_row_id,
                    worker_registry_id,
                    worker_instance_id,
                    job_type,
                    expected_execution_version,
                    status,
                    expires_at,
                    created_at,
                    updated_at,
                    version
                )

                SELECT
                    s.event_id,
                    e.id,
                    w.id,
                    s.worker_instance_id,
                    s.job_type,
                    s.expected_execution_version,
                    'OPEN',

                    stamp.ts + interval '300 seconds',

                    stamp.ts,
                    stamp.ts,
                    0

                FROM stored_event o

                JOIN worker_assignment_inbox s
                    ON s.event_id = o.event_id

                JOIN job_executions e
                    ON e.execution_id = s.execution_id
                   AND e.job_id = s.job_id

                JOIN workers w
                    ON w.worker_id = s.worker_id
                   AND w.instance_id =
                       s.worker_instance_id

                CROSS JOIN stamp
                """,

                eventId
        );

        assertEquals(
                1,
                inserted,
                "Assignment intent fixture insertion failed"
        );
    }

    static String status(
            JdbcTemplate jdbc,
            UUID eventId
    ) {

        return jdbc.queryForObject(
                """
                SELECT status

                FROM execution_assignment_intents

                WHERE event_id = ?
                """,

                String.class,

                eventId
        );
    }

    static void expire(
            JdbcTemplate jdbc,
            UUID eventId
    ) {

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents

                        SET created_at =
                                clock_timestamp()
                                    - interval '120 seconds',

                            expires_at =
                                clock_timestamp()
                                    - interval '60 seconds',

                            updated_at = clock_timestamp()

                        WHERE event_id = ?
                          AND status = 'OPEN'
                        """,

                        eventId
                )
        );
    }

    static void obsolete(
            JdbcTemplate jdbc,
            UUID eventId
    ) {

        assertEquals(
                1,

                jdbc.update(
                        """
                        WITH stamp AS MATERIALIZED (
                            SELECT clock_timestamp() AS ts
                        )

                        UPDATE execution_assignment_intents i

                        SET status = 'OBSOLETE',

                            closed_at = stamp.ts,

                            close_reason =
                                'ASSIGNMENT_SUPERSEDED',

                            updated_at = GREATEST(
                                i.updated_at,
                                stamp.ts
                            ),

                            version = i.version + 1

                        FROM stamp

                        WHERE i.event_id = ?
                          AND i.status = 'OPEN'
                        """,

                        eventId
                )
        );
    }
}
