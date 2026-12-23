package com.taskmesh.backend.integration;

import com.taskmesh.backend.assignment.AssignmentReceiptService;
import com.taskmesh.backend.assignment.AssignmentReceiptService.*;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.repository.AppUserRepository;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.UserRole;

import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.EventJsonCodec;
import com.taskmesh.common.event.ExecutionAssignmentEvent;
import com.taskmesh.common.event.ExecutionAssignmentPayload;
import com.taskmesh.common.event.KafkaTopic;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class AssignmentReceiptServiceIntegrationTest {

    @Autowired
    private AssignmentReceiptService service;

    @Autowired
    private com.taskmesh.backend.worker.WorkerLifecycleService lifecycle;

    @Autowired
    private jakarta.persistence.EntityManager entityManager;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AppUserRepository userRepository;

    private static final String TOPIC =
            KafkaTopic.ASSIGNMENTS.topicName();

    private final EventJsonCodec codec =
            new EventJsonCodec();

    private String workerId;

    private UUID instanceId;

    private UUID executionId;

    private long jobId;

    @BeforeEach
    void initialize() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        workerId = "receipt-test-" + UUID.randomUUID();

        instanceId = UUID.randomUUID();

        executionId = UUID.randomUUID();

        var user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName("Assignment Receipt Test User");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(UserRole.OPERATOR);
        user.setEnabled(true);

        long userId = userRepository.saveAndFlush(user)
                .getId();

        jobId = jdbc.queryForObject(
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
                    ?,
                    'Assignment Receipt Test Job',
                    'SIMULATION',
                    'ACTIVE',
                    'NORMAL',
                    '{"durationMs":500}'::jsonb
                )
                RETURNING id
                """,
                Long.class,
                userId
        );

        jdbc.update(
                """
                INSERT INTO job_executions (
                    execution_id,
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
                    version
                )
                VALUES (
                    ?, ?, ?,
                    'MANUAL',
                    'QUEUED',
                    'SIMULATION',
                    'NORMAL',
                    '{"durationMs":500}'::jsonb,
                    300, 3, 10,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    3
                )
                """,
                executionId,
                jobId,
                userId
        );

        jdbc.update(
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
                    last_heartbeat_at
                )
                VALUES (
                    ?, ?,
                    'Receipt Test Worker',
                    'ONLINE',
                    '0.0.1-SNAPSHOT',
                    2,
                    0,
                    10,
                    '["SIMULATION"]'::jsonb,
                    CURRENT_TIMESTAMP
                )
                """,
                workerId,
                instanceId
        );
    }

    private EventEnvelope event() {

        return event(
                executionId,
                instanceId,
                3L,
                JobType.SIMULATION
        );
    }

    private EventEnvelope event(
            UUID execution,
            UUID instance,
            long version,
            JobType type
    ) {

        return ExecutionAssignmentEvent.create(
                new ExecutionAssignmentPayload(
                        execution,
                        jobId,
                        workerId,
                        instance,
                        type,
                        version
                ),
                Instant.parse(
                        "2026-12-23T00:00:00Z"
                )
        );
    }

    private Disposition receive(
            EventEnvelope event,
            long offset
    ) {

        return service.receive(
                workerId,
                TOPIC,
                event.aggregateId(),
                0,
                offset,
                codec.encode(event)
        );
    }

    private long count() {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM worker_assignment_inbox
                WHERE worker_id = ?
                """,
                Long.class,
                workerId
        );
    }

    private String reason(UUID eventId) {

        return jdbc.queryForObject(
                """
                SELECT obsolete_reason
                FROM worker_assignment_inbox
                WHERE event_id = ?
                """,
                String.class,
                eventId
        );
    }

    @Test
    void shouldPersistValidAssignmentWithoutGrantingOwnership() {

        var event = event();

        assertEquals(
                Disposition.DURABLY_QUEUED,
                receive(event, 10L)
        );

        assertEquals(1L, count());

        assertEquals(
                "PENDING",
                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM worker_assignment_inbox
                        WHERE event_id = ?
                        """,
                        String.class,
                        event.eventId()
                )
        );

        assertEquals(
                "QUEUED",
                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM job_executions
                        WHERE execution_id = ?
                        """,
                        String.class,
                        executionId
                )
        );

        assertEquals(
                0,
                jdbc.queryForObject(
                        """
                        SELECT active_jobs
                        FROM workers
                        WHERE worker_id = ?
                        """,
                        Integer.class,
                        workerId
                )
        );

        assertEquals(
                0L,
                jdbc.queryForObject(
                        "SELECT COUNT(*) FROM execution_attempts",
                        Long.class
                )
        );

        assertEquals(
                0L,
                jdbc.queryForObject(
                        "SELECT COUNT(*) FROM execution_leases",
                        Long.class
                )
        );
    }

    @Test
    void shouldConfirmIdenticalDuplicateAfterExecutionAdvances() {

        var event = event();

        receive(event, 10L);

        jdbc.update(
                """
                UPDATE job_executions
                SET version = 4
                WHERE execution_id = ?
                """,
                executionId
        );

        assertEquals(
                Disposition.DURABLE_DUPLICATE,
                receive(event, 10L)
        );

        assertEquals(1L, count());
    }

    @Test
    void shouldDeduplicateRepublishedEventAtAnotherOffset() {

        var event = event();

        receive(event, 10L);

        assertEquals(
                Disposition.DURABLE_DUPLICATE,
                receive(event, 11L)
        );

        assertEquals(1L, count());

        assertEquals(
                10L,
                jdbc.queryForObject(
                        """
                        SELECT kafka_offset
                        FROM worker_assignment_inbox
                        WHERE event_id = ?
                        """,
                        Long.class,
                        event.eventId()
                )
        );
    }

    @Test
    void shouldRejectConflictingContentsForExistingEventId() {

        var original = event();

        receive(original, 10L);

        var changed = new ExecutionAssignmentPayload(
                executionId,
                jobId,
                workerId,
                instanceId,
                JobType.SIMULATION,
                4L
        );

        var conflict = new EventEnvelope(
                original.eventId(),
                original.eventType(),
                original.eventVersion(),
                original.aggregateType(),
                original.aggregateId(),
                original.correlationId(),
                original.causationId(),
                original.occurredAt(),
                original.producer(),
                changed.toPayload()
        );

        assertThrows(
                ReceiptConflictException.class,
                () -> receive(conflict, 11L)
        );
    }

    @Test
    void shouldRejectDifferentEventAtOccupiedOffset() {

        receive(event(), 10L);

        assertThrows(
                ReceiptConflictException.class,
                () -> receive(event(), 10L)
        );
    }

    @Test
    void shouldRejectCrossWorkerReceipt() {

        var event = event();

        assertThrows(
                SecurityException.class,
                () -> service.receive(
                        "another-worker",
                        TOPIC,
                        event.aggregateId(),
                        0,
                        10L,
                        codec.encode(event)
                )
        );
    }

    @Test
    void shouldRejectStaleWorkerIncarnation() {

        var stale = event(
                executionId,
                UUID.randomUUID(),
                3L,
                JobType.SIMULATION
        );

        assertThrows(
                ReceiptConflictException.class,
                () -> receive(stale, 10L)
        );
    }

    @Test
    void shouldPersistMissingExecutionAsObsolete() {

        var missing = event(
                UUID.randomUUID(),
                instanceId,
                3L,
                JobType.SIMULATION
        );

        assertEquals(
                Disposition.OBSOLETE_CONFIRMED,
                receive(missing, 10L)
        );

        assertEquals(
                "EXECUTION_MISSING",
                reason(missing.eventId())
        );

        assertEquals(1L, count());
    }

    @Test
    void shouldPersistAdvancedExecutionVersionAsObsolete() {

        var stale = event(
                executionId,
                instanceId,
                2L,
                JobType.SIMULATION
        );

        assertEquals(
                Disposition.OBSOLETE_CONFIRMED,
                receive(stale, 10L)
        );

        assertEquals(
                "EXECUTION_VERSION_ADVANCED",
                reason(stale.eventId())
        );
    }

    @Test
    void shouldRejectFutureExecutionVersionWithoutAcceptance() {

        var future = event(
                executionId,
                instanceId,
                4L,
                JobType.SIMULATION
        );

        assertThrows(
                ReceiptRetryableException.class,
                () -> receive(future, 10L)
        );
    }

    @Test
    void shouldRejectReceiptWhenWorkerIsNotReady() {

        jdbc.update(
                """
                UPDATE workers
                SET status = 'REGISTERING'
                WHERE worker_id = ?
                """,
                workerId
        );

        assertThrows(
                ReceiptRetryableException.class,
                () -> receive(event(), 10L)
        );
    }

    @Test
    void shouldRejectIncorrectExecutionJobType() {

        var invalid = event(
                executionId,
                instanceId,
                3L,
                JobType.CHECKSUM
        );

        assertThrows(
                ReceiptConflictException.class,
                () -> receive(invalid, 10L)
        );
    }

    @Test
    void shouldNotAcceptExecutionWhileParentJobIsPaused() {

        jdbc.update(
                """
                UPDATE jobs
                SET status = 'PAUSED'
                WHERE id = ?
                """,
                jobId
        );

        assertThrows(
                ReceiptRetryableException.class,
                () -> receive(event(), 10L)
        );
    }

    @Test
    void shouldReconcilePendingAssignmentsOnWorkerReplacement() {

        var first = event();
        var second = event();

        var missing = event(
                UUID.randomUUID(),
                instanceId,
                3L,
                JobType.SIMULATION
        );

        assertEquals(
                Disposition.DURABLY_QUEUED,
                receive(first, 10L)
        );

        assertEquals(
                Disposition.DURABLY_QUEUED,
                receive(second, 11L)
        );

        assertEquals(
                Disposition.OBSOLETE_CONFIRMED,
                receive(missing, 12L)
        );

        lifecycle.offline(workerId, instanceId);

        // Avoid stale managed entities when multiple
        // lifecycle operations share a test transaction.
        entityManager.clear();

        UUID replacementId = UUID.randomUUID();

        var replacement =
                new com.taskmesh.backend.worker
                        .WorkerRegistrationRequest(
                        workerId,
                        replacementId,
                        "Replacement Worker",
                        "localhost",
                        "0.0.1-SNAPSHOT",
                        2,
                        10,
                        java.util.List.of(JobType.SIMULATION)
                );

        lifecycle.replace(
                replacement,
                instanceId
        );

        assertEquals(
                replacementId,
                jdbc.queryForObject(
                        """
                        SELECT instance_id
                        FROM workers
                        WHERE worker_id = ?
                        """,
                        UUID.class,
                        workerId
                )
        );

        for (var receipt : java.util.List.of(first, second)) {

            var stored = jdbc.queryForMap(
                    """
                    SELECT status, obsolete_reason, version
                    FROM worker_assignment_inbox
                    WHERE event_id = ?
                    """,
                    receipt.eventId()
            );

            assertEquals(
                    "OBSOLETE",
                    stored.get("status")
            );

            assertEquals(
                    "WORKER_INSTANCE_REPLACED",
                    stored.get("obsolete_reason")
            );

            assertEquals(
                    1L,
                    stored.get("version")
            );
        }

        assertEquals(
                "EXECUTION_MISSING",
                reason(missing.eventId())
        );

        assertEquals(3L, count());

        var execution = jdbc.queryForMap(
                """
                SELECT status, version
                FROM job_executions
                WHERE execution_id = ?
                """,
                executionId
        );

        assertEquals(
                "QUEUED",
                execution.get("status")
        );

        assertEquals(
                3L,
                execution.get("version")
        );
    }
}
