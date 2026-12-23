package com.taskmesh.backend.integration;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Transactional;

import java.sql.SQLException;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class WorkerResultInboxSchemaIntegrationTest {

    @Autowired
    private JdbcTemplate jdbc;

    private record Fixture(
            UUID assignmentId,
            long attemptId,
            long executionRowId,
            long workerRegistryId,
            UUID instanceId
    ) {}

    @BeforeEach
    void verifyTestDatabase() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );
    }

    private Fixture fixture() {

        UUID suffix = UUID.randomUUID();

        UUID instanceId = UUID.randomUUID();

        UUID assignmentId = UUID.randomUUID();

        String workerId = "result-schema-" + suffix;

        Long userId = jdbc.queryForObject(
                """
                INSERT INTO app_users (
                    email,
                    full_name,
                    password_hash,
                    role,
                    enabled
                )
                VALUES (?, ?, ?, 'OPERATOR', false)
                RETURNING id
                """,
                Long.class,
                suffix + "@taskmesh-test.invalid",
                "Result Schema Test",
                "$2a$12$" + "a".repeat(53)
        );

        Long jobId = jdbc.queryForObject(
                """
                INSERT INTO jobs (
                    created_by,
                    name,
                    job_type,
                    status,
                    priority,
                    payload
                )
                VALUES (
                    ?, ?,
                    'SIMULATION',
                    'ACTIVE',
                    'NORMAL',
                    '{"durationMs":500}'::jsonb
                )
                RETURNING id
                """,
                Long.class,
                userId,
                "Result Schema " + suffix
        );

        Long workerRegistryId = jdbc.queryForObject(
                """
                INSERT INTO workers (
                    worker_id,
                    instance_id,
                    worker_name,
                    status,
                    software_version,
                    max_concurrent_jobs,
                    active_jobs,
                    heartbeat_interval_seconds,
                    supported_job_types,
                    metadata
                )
                VALUES (
                    ?, ?, ?,
                    'REGISTERING',
                    'test',
                    2,
                    0,
                    10,
                    '["SIMULATION"]'::jsonb,
                    '{}'::jsonb
                )
                RETURNING id
                """,
                Long.class,
                workerId,
                instanceId,
                "Result Schema Worker"
        );

        Long executionRowId = jdbc.queryForObject(
                """
                INSERT INTO job_executions (
                    job_id,
                    triggered_by,
                    trigger_type,
                    status,
                    job_type,
                    priority,
                    payload,
                    timeout_seconds,
                    max_retries,
                    retry_delay_seconds,
                    scheduled_at,
                    available_at,
                    queued_at,
                    started_at,
                    attempt_count,
                    version
                )
                VALUES (
                    ?, ?,
                    'MANUAL',
                    'RUNNING',
                    'SIMULATION',
                    'NORMAL',
                    '{"durationMs":500}'::jsonb,
                    300,
                    3,
                    10,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    1,
                    4
                )
                RETURNING id
                """,
                Long.class,
                jobId,
                userId
        );

        UUID executionId = jdbc.queryForObject(
                """
                SELECT execution_id
                FROM job_executions
                WHERE id = ?
                """,
                UUID.class,
                executionRowId
        );

        jdbc.update(
                """
                INSERT INTO worker_assignment_inbox (
                    event_id,
                    execution_id,
                    job_id,
                    worker_id,
                    worker_instance_id,
                    job_type,
                    expected_execution_version,
                    correlation_id,
                    occurred_at,
                    kafka_partition,
                    kafka_offset
                )
                VALUES (
                    ?, ?, ?, ?, ?,
                    'SIMULATION',
                    3,
                    ?,
                    CURRENT_TIMESTAMP,
                    0,
                    0
                )
                """,
                assignmentId,
                executionId,
                jobId,
                workerId,
                instanceId,
                assignmentId
        );

        Long attemptId = jdbc.queryForObject(
                """
                INSERT INTO execution_attempts (
                    execution_id,
                    worker_id,
                    worker_instance_id,
                    attempt_number,
                    status,
                    fencing_token,
                    started_at
                )
                VALUES (
                    ?, ?, ?,
                    1,
                    'RUNNING',
                    100,
                    CURRENT_TIMESTAMP
                )
                RETURNING id
                """,
                Long.class,
                executionRowId,
                workerRegistryId,
                instanceId
        );

        return new Fixture(
                assignmentId,
                attemptId,
                executionRowId,
                workerRegistryId,
                instanceId
        );
    }

    private void insert(
            Fixture fixture,
            UUID reportId,
            UUID assignmentId,
            long fencingToken,
            String reportedStatus,
            String payload,
            String errorCode,
            String errorMessage
    ) {

        int inserted = jdbc.update(
                """
                INSERT INTO worker_result_inbox (
                    report_id,
                    assignment_event_id,
                    attempt_id,
                    execution_row_id,
                    worker_registry_id,
                    worker_instance_id,
                    fencing_token,
                    execution_version,
                    started_at,
                    finished_at,
                    reported_status,
                    result_payload,
                    error_code,
                    error_message
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?, ?,
                    4,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    ?,
                    CAST(? AS jsonb),
                    ?,
                    ?
                )
                """,
                reportId,
                assignmentId,
                fixture.attemptId(),
                fixture.executionRowId(),
                fixture.workerRegistryId(),
                fixture.instanceId(),
                fencingToken,
                reportedStatus,
                payload,
                errorCode,
                errorMessage
        );

        assertEquals(1, inserted);
    }

    private UUID insertSuccess(Fixture fixture) {

        UUID reportId = UUID.randomUUID();

        insert(
                fixture,
                reportId,
                fixture.assignmentId(),
                100,
                "SUCCEEDED",
                "{\"completed\":true}",
                null,
                null
        );

        return reportId;
    }

    private void expectSqlState(
            String expected,
            Runnable operation
    ) {

        var error = assertThrows(
                DataIntegrityViolationException.class,
                operation::run
        );

        var cause = assertInstanceOf(
                SQLException.class,
                error.getMostSpecificCause()
        );

        assertEquals(
                expected,
                cause.getSQLState()
        );
    }

    @Test
    void shouldStoreSuccessfulReportWithoutChangingExecutionState() {

        var fixture = fixture();

        UUID reportId = insertSuccess(fixture);

        var row = jdbc.queryForMap(
                """
                SELECT
                    status,
                    reported_status,
                    version,
                    processed_at,
                    rejection_reason
                FROM worker_result_inbox
                WHERE report_id = ?
                """,
                reportId
        );

        assertEquals("PENDING", row.get("status"));

        assertEquals(
                "SUCCEEDED",
                row.get("reported_status")
        );

        assertEquals(0L, row.get("version"));

        assertNull(row.get("processed_at"));

        assertNull(row.get("rejection_reason"));

        assertEquals(
                "RUNNING",
                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM job_executions
                        WHERE id = ?
                        """,
                        String.class,
                        fixture.executionRowId()
                )
        );

        assertEquals(
                "RUNNING",
                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM execution_attempts
                        WHERE id = ?
                        """,
                        String.class,
                        fixture.attemptId()
                )
        );
    }

    @Test
    void shouldAcceptAllValidFailureClassifications() {

        List<String[]> outcomes = List.of(

                new String[]{
                        "FAILED", "INVALID_PAYLOAD"
                },

                new String[]{
                        "FAILED", "HANDLER_NOT_FOUND"
                },

                new String[]{
                        "FAILED", "PERMANENT_FAILURE"
                },

                new String[]{
                        "FAILED", "TRANSIENT_FAILURE"
                },

                new String[]{
                        "TIMED_OUT", "TIMED_OUT"
                },

                new String[]{
                        "CANCELLED", "CANCELLED"
                }
        );

        for (String[] outcome : outcomes) {

            var fixture = fixture();

            insert(
                    fixture,
                    UUID.randomUUID(),
                    fixture.assignmentId(),
                    100,
                    outcome[0],
                    null,
                    outcome[1],
                    "Controlled test failure"
            );
        }
    }

    @Test
    void shouldRejectDuplicateReportIdentity() {

        var first = fixture();

        var second = fixture();

        UUID reportId = insertSuccess(first);

        expectSqlState(
                "23505",
                () -> insert(
                        second,
                        reportId,
                        second.assignmentId(),
                        100,
                        "SUCCEEDED",
                        "{}",
                        null,
                        null
                )
        );
    }

    @Test
    void shouldRejectSecondReportForSameAttempt() {

        var fixture = fixture();

        insertSuccess(fixture);

        expectSqlState(
                "23505",
                () -> insertSuccess(fixture)
        );
    }

    @Test
    void shouldRejectMismatchedAttemptFencingToken() {

        var fixture = fixture();

        expectSqlState(
                "23503",
                () -> insert(
                        fixture,
                        UUID.randomUUID(),
                        fixture.assignmentId(),
                        99,
                        "SUCCEEDED",
                        "{}",
                        null,
                        null
                )
        );
    }

    @Test
    void shouldRejectMissingAssignmentReference() {

        var fixture = fixture();

        expectSqlState(
                "23503",
                () -> insert(
                        fixture,
                        UUID.randomUUID(),
                        UUID.randomUUID(),
                        100,
                        "SUCCEEDED",
                        "{}",
                        null,
                        null
                )
        );
    }

    @Test
    void shouldRejectNonObjectResultPayload() {

        var fixture = fixture();

        expectSqlState(
                "23514",
                () -> insert(
                        fixture,
                        UUID.randomUUID(),
                        fixture.assignmentId(),
                        100,
                        "SUCCEEDED",
                        "[1,2,3]",
                        null,
                        null
                )
        );
    }

    @Test
    void shouldRejectOversizedResultPayload() {

        var fixture = fixture();

        UUID reportId = insertSuccess(fixture);

        expectSqlState(
                "23514",
                () -> jdbc.update(
                        """
                        UPDATE worker_result_inbox
                        SET result_payload =
                            jsonb_build_object(
                                'value',
                                repeat('a', 1048576)
                            )
                        WHERE report_id = ?
                        """,
                        reportId
                )
        );
    }

    @Test
    void shouldRejectInconsistentOutcomeClassification() {

        var fixture = fixture();

        expectSqlState(
                "23514",
                () -> insert(
                        fixture,
                        UUID.randomUUID(),
                        fixture.assignmentId(),
                        100,
                        "FAILED",
                        null,
                        "CANCELLED",
                        "Inconsistent classification"
                )
        );
    }

    @Test
    void shouldRejectTerminalDispositionWithoutProcessingTimestamp() {

        UUID reportId = insertSuccess(fixture());

        expectSqlState(
                "23514",
                () -> jdbc.update(
                        """
                        UPDATE worker_result_inbox
                        SET status = 'APPLIED'
                        WHERE report_id = ?
                        """,
                        reportId
                )
        );
    }

    @Test
    void shouldRepresentAppliedAndRejectedDispositions() {

        UUID applied = insertSuccess(fixture());

        UUID rejected = insertSuccess(fixture());

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE worker_result_inbox
                        SET status = 'APPLIED',
                            processed_at = CURRENT_TIMESTAMP,
                            updated_at = CURRENT_TIMESTAMP,
                            version = version + 1
                        WHERE report_id = ?
                        """,
                        applied
                )
        );

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE worker_result_inbox
                        SET status = 'REJECTED',
                            rejection_reason = 'LEASE_EXPIRED',
                            processed_at = CURRENT_TIMESTAMP,
                            updated_at = CURRENT_TIMESTAMP,
                            version = version + 1
                        WHERE report_id = ?
                        """,
                        rejected
                )
        );

        assertEquals(
                "APPLIED",
                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM worker_result_inbox
                        WHERE report_id = ?
                        """,
                        String.class,
                        applied
                )
        );

        assertEquals(
                "LEASE_EXPIRED",
                jdbc.queryForObject(
                        """
                        SELECT rejection_reason
                        FROM worker_result_inbox
                        WHERE report_id = ?
                        """,
                        String.class,
                        rejected
                )
        );
    }

    @Test
    void shouldRejectCompletionBeforeExecutionStart() {

        UUID reportId = insertSuccess(fixture());

        expectSqlState(
                "23514",
                () -> jdbc.update(
                        """
                        UPDATE worker_result_inbox
                        SET finished_at =
                            started_at - interval '1 second'
                        WHERE report_id = ?
                        """,
                        reportId
                )
        );
    }
}
