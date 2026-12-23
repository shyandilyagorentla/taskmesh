package com.taskmesh.backend.integration;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;

import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;

import java.time.Instant;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class WorkerAssignmentInboxSchemaIntegrationTest {

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private String workerId;

    private UUID instanceId;

    private UUID executionId;

    private static final Instant OCCURRED_AT =
            Instant.parse("2026-12-23T00:00:00Z");

    @BeforeEach
    void initialize() {

        String database = jdbcTemplate.queryForObject(
                "SELECT current_database()",
                String.class
        );

        assertEquals(
                "taskmesh_test",
                database,
                "Integration tests require the isolated test database"
        );

        workerId = "inbox-test-" + UUID.randomUUID();

        instanceId = UUID.randomUUID();

        executionId = UUID.randomUUID();

        createWorker(workerId, instanceId);
    }

    private void createWorker(
            String logicalId,
            UUID processId
    ) {

        int inserted = jdbcTemplate.update(
                """
                INSERT INTO workers (
                    worker_id,
                    instance_id,
                    worker_name,
                    hostname,
                    status,
                    software_version,
                    max_concurrent_jobs,
                    active_jobs,
                    heartbeat_interval_seconds,
                    supported_job_types,
                    metadata
                )
                VALUES (
                    ?, ?,
                    'Assignment Inbox Test Worker',
                    'localhost',
                    'REGISTERING',
                    '0.0.1-SNAPSHOT',
                    2,
                    0,
                    10,
                    '["SIMULATION"]'::jsonb,
                    '{}'::jsonb
                )
                """,
                logicalId,
                processId
        );

        assertEquals(1, inserted);
    }

    private int insert(
            UUID eventId,
            String logicalWorkerId,
            UUID processId,
            int partition,
            long offset,
            long executionVersion,
            String jobType,
            String status,
            String obsoleteReason
    ) {

        return jdbcTemplate.update(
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
                    kafka_offset,
                    status,
                    obsolete_reason
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?
                )
                """,
                eventId,
                executionId,
                15L,
                logicalWorkerId,
                processId,
                jobType,
                executionVersion,
                eventId,
                Timestamp.from(OCCURRED_AT),
                partition,
                offset,
                status,
                obsoleteReason
        );
    }

    private int insertPending(
            UUID eventId,
            long offset
    ) {

        return insert(
                eventId,
                workerId,
                instanceId,
                0,
                offset,
                3L,
                "SIMULATION",
                "PENDING",
                null
        );
    }

    @Test
    void shouldPersistPendingAssignmentReceipt() {

        UUID eventId = UUID.randomUUID();

        assertEquals(
                1,
                insertPending(eventId, 10L)
        );

        var stored = jdbcTemplate.queryForMap(
                """
                SELECT *
                FROM worker_assignment_inbox
                WHERE event_id = ?
                """,
                eventId
        );

        assertEquals(eventId, stored.get("event_id"));

        assertEquals(
                executionId,
                stored.get("execution_id")
        );

        assertEquals(
                workerId,
                stored.get("worker_id")
        );

        assertEquals(
                instanceId,
                stored.get("worker_instance_id")
        );

        assertEquals(
                "PENDING",
                stored.get("status")
        );

        assertEquals(
                "SIMULATION",
                stored.get("job_type")
        );

        assertEquals(
                3L,
                stored.get("expected_execution_version")
        );

        assertEquals(
                10L,
                stored.get("kafka_offset")
        );

        assertEquals(
                1,
                stored.get("event_version")
        );

        assertEquals(
                0L,
                stored.get("version")
        );

        assertNull(
                stored.get("obsolete_reason")
        );

        assertNotNull(
                stored.get("received_at")
        );
    }

    @Test
    void shouldRejectDuplicateEventIdentity() {

        UUID eventId = UUID.randomUUID();

        insertPending(eventId, 10L);

        assertThrows(
                DuplicateKeyException.class,
                () -> insertPending(
                        eventId,
                        11L
                )
        );
    }

    @Test
    void shouldRejectConflictingEventAtSameWorkerOffset() {

        insertPending(
                UUID.randomUUID(),
                10L
        );

        assertThrows(
                DuplicateKeyException.class,
                () -> insertPending(
                        UUID.randomUUID(),
                        10L
                )
        );
    }

    @Test
    void shouldIsolateOffsetsBetweenLogicalWorkers() {

        String secondWorker =
                "inbox-test-" + UUID.randomUUID();

        UUID secondInstance =
                UUID.randomUUID();

        createWorker(
                secondWorker,
                secondInstance
        );

        assertEquals(
                1,
                insertPending(
                        UUID.randomUUID(),
                        10L
                )
        );

        assertEquals(
                1,
                insert(
                        UUID.randomUUID(),
                        secondWorker,
                        secondInstance,
                        0,
                        10L,
                        3L,
                        "SIMULATION",
                        "PENDING",
                        null
                )
        );

        Integer count = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM worker_assignment_inbox
                WHERE worker_id IN (?, ?)
                  AND kafka_partition = 0
                  AND kafka_offset = 10
                """,
                Integer.class,
                workerId,
                secondWorker
        );

        assertEquals(2, count);
    }

    @Test
    void shouldRejectNegativeExpectedExecutionVersion() {

        assertThrows(
                DataIntegrityViolationException.class,
                () -> insert(
                        UUID.randomUUID(),
                        workerId,
                        instanceId,
                        0,
                        10L,
                        -1L,
                        "SIMULATION",
                        "PENDING",
                        null
                )
        );
    }

    @Test
    void shouldRejectUnregisteredWorkerReference() {

        assertThrows(
                DataIntegrityViolationException.class,
                () -> insert(
                        UUID.randomUUID(),
                        "missing-worker-" + UUID.randomUUID(),
                        instanceId,
                        0,
                        10L,
                        3L,
                        "SIMULATION",
                        "PENDING",
                        null
                )
        );
    }

    @Test
    void shouldPersistObsoleteAssignmentWithReason() {

        UUID eventId = UUID.randomUUID();

        assertEquals(
                1,
                insert(
                        eventId,
                        workerId,
                        instanceId,
                        0,
                        10L,
                        3L,
                        "SIMULATION",
                        "OBSOLETE",
                        "EXECUTION_MISSING"
                )
        );

        var stored = jdbcTemplate.queryForMap(
                """
                SELECT status, obsolete_reason
                FROM worker_assignment_inbox
                WHERE event_id = ?
                """,
                eventId
        );

        assertEquals(
                "OBSOLETE",
                stored.get("status")
        );

        assertEquals(
                "EXECUTION_MISSING",
                stored.get("obsolete_reason")
        );
    }

    @Test
    void shouldRequireReasonForObsoleteAssignment() {

        assertThrows(
                DataIntegrityViolationException.class,
                () -> insert(
                        UUID.randomUUID(),
                        workerId,
                        instanceId,
                        0,
                        10L,
                        3L,
                        "SIMULATION",
                        "OBSOLETE",
                        null
                )
        );
    }

    @Test
    void shouldRejectObsoleteReasonForPendingAssignment() {

        assertThrows(
                DataIntegrityViolationException.class,
                () -> insert(
                        UUID.randomUUID(),
                        workerId,
                        instanceId,
                        0,
                        10L,
                        3L,
                        "SIMULATION",
                        "PENDING",
                        "EXECUTION_MISSING"
                )
        );
    }

    @Test
    void shouldRejectUnsupportedJobType() {

        assertThrows(
                DataIntegrityViolationException.class,
                () -> insert(
                        UUID.randomUUID(),
                        workerId,
                        instanceId,
                        0,
                        10L,
                        3L,
                        "UNSUPPORTED",
                        "PENDING",
                        null
                )
        );
    }
}
