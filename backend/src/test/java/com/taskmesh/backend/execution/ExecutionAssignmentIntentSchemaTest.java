package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;

import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(properties = {
        "taskmesh.execution.distributed.enabled=true",
        "taskmesh.execution.enabled=false",
        "taskmesh.worker.presence.enabled=true",
        "taskmesh.worker.presence.namespace=test-dispatch",
        "taskmesh.worker.reconciliation.enabled=false"
})
@ActiveProfiles("test")
@Transactional
class ExecutionAssignmentIntentSchemaTest {

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private DistributedDispatchEligibilityService eligibility;

    @Autowired
    private DistributedExecutionDiscoveryService discovery;

    @Autowired
    private DistributedAssignmentDispatchService dispatcher;

    @Autowired
    private DistributedAssignmentIntentAuthorizationService
            authorization;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JobRepository jobs;

    private long jobId;

    private long executionRowId;

    private UUID executionId;

    private long workerRegistryId;

    private String workerId;

    private UUID workerInstanceId;

    private OffsetDateTime now;

    @BeforeEach
    void prepare() {

        assertEquals(
                "taskmesh_test",

                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        now = jdbc.queryForObject(
                "SELECT clock_timestamp()",
                OffsetDateTime.class
        );

        assertNotNull(now);

        AppUser actor = new AppUser();

        actor.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        actor.setFullName(
                "Assignment Intent Schema Test User"
        );

        actor.setPasswordHash(
                "test-only-password-hash"
        );

        actor.setRole(UserRole.OPERATOR);

        actor.setEnabled(true);

        long actorId = users.saveAndFlush(
                actor
        ).getId();

        Job job = new Job();

        job.setCreatedBy(actorId);

        job.setName(
                "Assignment intent schema test job"
        );

        job.setDescription(
                "Durable assignment constraint fixture"
        );

        job.setJobType(JobType.SIMULATION);

        job.setPriority(JobPriority.NORMAL);

        job.setStatus(JobStatus.ACTIVE);

        job.setPayload(
                Map.of("durationMs", 500)
        );

        job.setTimeoutSeconds(300);

        job.setMaxRetries(3);

        job.setRetryDelaySeconds(10);

        jobId = jobs.saveAndFlush(job).getId();

        executionId = UUID.randomUUID();

        executionRowId = jdbc.queryForObject(
                """
                INSERT INTO job_executions (
                    execution_id,
                    job_id,
                    trigger_type,
                    status,
                    job_type,
                    priority,
                    payload,
                    timeout_seconds,
                    max_retries,
                    retry_delay_seconds,
                    attempt_count,
                    scheduled_at,
                    available_at,
                    queued_at
                )
                VALUES (
                    ?, ?,
                    'DEPENDENCY',
                    'QUEUED',
                    'SIMULATION',
                    'NORMAL',
                    '{"durationMs":500}'::jsonb,
                    300,
                    3,
                    10,
                    0,
                    clock_timestamp() - interval '120 seconds',
                    clock_timestamp() - interval '60 seconds',
                    clock_timestamp() - interval '30 seconds'
                )
                RETURNING id
                """,

                Long.class,

                executionId,
                jobId
        );

        workerId =
                "intent-schema-" + UUID.randomUUID();

        workerInstanceId =
                UUID.randomUUID();

        workerRegistryId = jdbc.queryForObject(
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
                    supported_job_types
                )
                VALUES (
                    ?, ?,
                    'Assignment intent schema worker',
                    'ONLINE',
                    'test-1.0',
                    2,
                    0,
                    60,
                    '["SIMULATION"]'::jsonb
                )
                RETURNING id
                """,

                Long.class,

                workerId,
                workerInstanceId
        );
    }

    @Test
    void shouldPersistOpenIntentWithoutEstablishingOwnership() {

        UUID event = createOutboxEvent();

        insertOpenIntent(
                event,
                now,
                now.plusSeconds(60)
        );

        var row = jdbc.queryForMap(
                """
                SELECT *
                FROM execution_assignment_intents
                WHERE event_id = ?
                """,

                event
        );

        assertEquals("OPEN", row.get("status"));

        assertEquals(
                executionRowId,

                ((Number) row.get(
                        "execution_row_id"
                )).longValue()
        );

        assertEquals(
                workerRegistryId,

                ((Number) row.get(
                        "worker_registry_id"
                )).longValue()
        );

        assertEquals(
                workerInstanceId,
                row.get("worker_instance_id")
        );

        assertEquals(
                "SIMULATION",
                row.get("job_type")
        );

        assertEquals(
                0L,

                ((Number) row.get(
                        "expected_execution_version"
                )).longValue()
        );

        assertNull(row.get("closed_at"));

        assertNull(row.get("close_reason"));

        assertEquals(
                0,

                jdbc.queryForObject(
                        """
                        SELECT active_jobs
                        FROM workers
                        WHERE id = ?
                        """,

                        Integer.class,

                        workerRegistryId
                )
        );

        assertEquals(
                "QUEUED",

                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM job_executions
                        WHERE id = ?
                        """,

                        String.class,

                        executionRowId
                )
        );

        for (String table : new String[]{
                "execution_attempts",
                "execution_leases"
        }) {

            assertEquals(
                    0L,

                    jdbc.queryForObject(
                            "SELECT count(*) FROM " + table
                            + " WHERE execution_id = ?",

                            Long.class,

                            executionRowId
                    )
            );
        }
    }

    @Test
    void shouldRejectSecondOpenIntentForSameExecution() {

        UUID first = createOutboxEvent();

        UUID second = createOutboxEvent();

        insertOpenIntent(
                first,
                now,
                now.plusSeconds(60)
        );

        assertConstraint(
                "uq_assignment_intent_open_execution",

                () -> insertOpenIntent(
                        second,
                        now,
                        now.plusSeconds(60)
                )
        );
    }

    @Test
    void shouldKeepExpiredOpenIntentBlockingReplacement() {

        UUID first = createOutboxEvent();

        UUID second = createOutboxEvent();

        insertOpenIntent(
                first,
                now.minusSeconds(120),
                now.minusSeconds(60)
        );

        assertConstraint(
                "uq_assignment_intent_open_execution",

                () -> insertOpenIntent(
                        second,
                        now,
                        now.plusSeconds(60)
                )
        );
    }

    @Test
    void shouldPermitReplacementAfterExplicitExpiration() {

        UUID first = createOutboxEvent();

        UUID second = createOutboxEvent();

        insertOpenIntent(
                first,
                now.minusSeconds(120),
                now.minusSeconds(60)
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents
                        SET status = 'EXPIRED',
                            closed_at = ?,
                            close_reason = 'ASSIGNMENT_TIMEOUT',
                            updated_at = ?,
                            version = version + 1
                        WHERE event_id = ?
                        """,

                        now,
                        now,
                        first
                )
        );

        insertOpenIntent(
                second,
                now,
                now.plusSeconds(60)
        );

        assertEquals(
                2L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM execution_assignment_intents
                        WHERE execution_row_id = ?
                        """,

                        Long.class,

                        executionRowId
                )
        );

        assertEquals(
                second,

                jdbc.queryForObject(
                        """
                        SELECT event_id
                        FROM execution_assignment_intents
                        WHERE execution_row_id = ?
                          AND status = 'OPEN'
                        """,

                        UUID.class,

                        executionRowId
                )
        );

        assertEquals(
                "EXPIRED",

                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM execution_assignment_intents
                        WHERE event_id = ?
                        """,

                        String.class,

                        first
                )
        );
    }

    @Test
    void shouldPreventReuseOfHistoricalEventIdentity() {

        UUID event = createOutboxEvent();

        insertOpenIntent(
                event,
                now,
                now.plusSeconds(60)
        );

        jdbc.update(
                """
                UPDATE execution_assignment_intents
                SET status = 'OBSOLETE',
                    closed_at = ?,
                    close_reason = 'EXECUTION_CHANGED',
                    updated_at = ?,
                    version = version + 1
                WHERE event_id = ?
                """,

                now,
                now,
                event
        );

        assertConstraint(
                "execution_assignment_intents_pkey",

                () -> insertOpenIntent(
                        event,
                        now,
                        now.plusSeconds(60)
                )
        );
    }

    @Test
    void shouldRejectIntentWithoutCorrespondingOutboxEvent() {

        assertConstraint(
                "fk_assignment_intent_outbox",

                () -> insertOpenIntent(
                        UUID.randomUUID(),
                        now,
                        now.plusSeconds(60)
                )
        );
    }

    @Test
    void shouldRejectMissingExecutionReference() {

        UUID event = createOutboxEvent();

        assertConstraint(
                "fk_assignment_intent_execution",

                () -> insertIntent(
                        event,
                        Long.MAX_VALUE,
                        workerRegistryId,
                        now,
                        now.plusSeconds(60)
                )
        );
    }

    @Test
    void shouldRejectMissingWorkerReference() {

        UUID event = createOutboxEvent();

        assertConstraint(
                "fk_assignment_intent_worker",

                () -> insertIntent(
                        event,
                        executionRowId,
                        Long.MAX_VALUE,
                        now,
                        now.plusSeconds(60)
                )
        );
    }

    @Test
    void shouldRejectTerminalIntentWithoutClosureMetadata() {

        UUID event = createOutboxEvent();

        insertOpenIntent(
                event,
                now,
                now.plusSeconds(60)
        );

        assertConstraint(
                "chk_assignment_intent_closure",

                () -> jdbc.update(
                        """
                        UPDATE execution_assignment_intents
                        SET status = 'CLAIMED'
                        WHERE event_id = ?
                        """,

                        event
                )
        );
    }

    @Test
    void shouldRejectInvalidAssignmentExpiry() {

        UUID event = createOutboxEvent();

        assertConstraint(
                "chk_assignment_intent_expiry",

                () -> insertOpenIntent(
                        event,
                        now,
                        now
                )
        );
    }


    @Test
    void shouldValidateDispatchWithoutMutatingOwnership() {

        var beforeWorker = jdbc.queryForMap(
                "SELECT * FROM workers WHERE id = ?",
                workerRegistryId
        );

        var beforeExecution = jdbc.queryForMap(
                "SELECT * FROM job_executions WHERE id = ?",
                executionRowId
        );

        var request = dispatchRequest();

        var eligible = eligibility.validate(
                request
        ).orElseThrow();

        assertEquals(
                request,
                eligible.request()
        );

        assertEquals(
                workerRegistryId,
                eligible.workerRegistryId()
        );

        assertEquals(
                2,
                eligible.dispatchAllowance()
        );

        assertEquals(
                beforeWorker,

                jdbc.queryForMap(
                        "SELECT * FROM workers WHERE id = ?",
                        workerRegistryId
                )
        );

        assertEquals(
                beforeExecution,

                jdbc.queryForMap(
                        "SELECT * FROM job_executions WHERE id = ?",
                        executionRowId
                )
        );

        for (String table : new String[]{
                "execution_assignment_intents",
                "worker_assignment_inbox",
                "execution_attempts",
                "execution_leases",
                "audit_logs",
                "outbox_events"
        }) {

            assertEquals(
                    0L,

                    jdbc.queryForObject(
                            "SELECT count(*) FROM " + table,
                            Long.class
                    ),

                    table
            );
        }
    }

    @Test
    void shouldRejectStaleWorkerIncarnation() {

        var request = dispatchRequest();

        jdbc.update(
                """
                UPDATE workers
                SET instance_id = ?
                WHERE id = ?
                """,

                UUID.randomUUID(),
                workerRegistryId
        );

        assertTrue(
                eligibility.validate(request).isEmpty()
        );
    }

    @Test
    void shouldRejectUnavailableAndUnsupportedWorkers() {

        jdbc.update(
                """
                UPDATE workers
                SET status = 'DRAINING'
                WHERE id = ?
                """,
                workerRegistryId
        );

        assertDispatchRejected();

        jdbc.update(
                """
                UPDATE workers
                SET status = 'ONLINE',
                    supported_job_types =
                        '["CHECKSUM"]'::jsonb
                WHERE id = ?
                """,
                workerRegistryId
        );

        assertDispatchRejected();

        jdbc.update(
                """
                UPDATE workers
                SET supported_job_types =
                    '["SIMULATION"]'::jsonb
                WHERE id = ?
                """,
                workerRegistryId
        );

        assertTrue(
                eligibility.validate(
                        dispatchRequest()
                ).isPresent()
        );
    }

    @Test
    void shouldRejectWorkerWithExhaustedDurableCapacity() {

        jdbc.update(
                """
                UPDATE workers
                SET active_jobs = max_concurrent_jobs
                WHERE id = ?
                """,
                workerRegistryId
        );

        assertDispatchRejected();

        jdbc.update(
                """
                UPDATE workers
                SET active_jobs = 1
                WHERE id = ?
                """,
                workerRegistryId
        );

        assertEquals(
                1,

                eligibility.validate(
                        dispatchRequest()
                ).orElseThrow()
                        .dispatchAllowance()
        );
    }

    @Test
    void shouldRejectDispatchForInactiveParentJob() {

        jdbc.update(
                """
                UPDATE jobs
                SET status = 'PAUSED'
                WHERE id = ?
                """,
                jobId
        );

        assertDispatchRejected();
    }

    @Test
    void shouldRejectStaleVersionAndIncorrectExecutionIdentity() {

        var original = dispatchRequest();

        jdbc.update(
                """
                UPDATE job_executions
                SET version = 1
                WHERE id = ?
                """,
                executionRowId
        );

        assertTrue(
                eligibility.validate(original).isEmpty()
        );

        var current =
                new DistributedDispatchEligibilityService
                        .DispatchRequest(
                                executionRowId,
                                executionId,
                                jobId,
                                JobType.SIMULATION,
                                1L,
                                workerId,
                                workerInstanceId
                        );

        assertTrue(
                eligibility.validate(current).isPresent()
        );

        var incorrect =
                new DistributedDispatchEligibilityService
                        .DispatchRequest(
                                executionRowId,
                                UUID.randomUUID(),
                                jobId,
                                JobType.SIMULATION,
                                1L,
                                workerId,
                                workerInstanceId
                        );

        assertTrue(
                eligibility.validate(incorrect).isEmpty()
        );
    }

    @Test
    void shouldRejectNonQueuedAndFutureExecutions() {

        jdbc.update(
                """
                UPDATE job_executions
                SET status = 'SCHEDULED'
                WHERE id = ?
                """,
                executionRowId
        );

        assertDispatchRejected();

        jdbc.update(
                """
                UPDATE job_executions
                SET status = 'QUEUED',
                    available_at =
                        clock_timestamp() + interval '1 hour'
                WHERE id = ?
                """,
                executionRowId
        );

        assertDispatchRejected();

        jdbc.update(
                """
                UPDATE job_executions
                SET available_at = scheduled_at,
                    queued_at = NULL
                WHERE id = ?
                """,
                executionRowId
        );

        assertDispatchRejected();

        jdbc.update(
                """
                UPDATE job_executions
                SET queued_at =
                    clock_timestamp() + interval '1 hour'
                WHERE id = ?
                """,
                executionRowId
        );

        assertDispatchRejected();
    }

    @Test
    void shouldRejectExhaustedExecutionAttemptAllowance() {

        jdbc.update(
                """
                UPDATE job_executions
                SET attempt_count = max_retries + 1
                WHERE id = ?
                """,
                executionRowId
        );

        assertDispatchRejected();
    }

    @Test
    void shouldRejectExistingRunningExecutionAttempt() {

        jdbc.update(
                """
                INSERT INTO execution_attempts (
                    execution_id,
                    worker_id,
                    worker_instance_id,
                    attempt_number,
                    fencing_token,
                    status,
                    started_at
                )
                VALUES (
                    ?, ?, ?,
                    1,
                    1,
                    'RUNNING',
                    ?
                )
                """,

                executionRowId,
                workerRegistryId,
                workerInstanceId,
                now.minusSeconds(30)
        );

        assertDispatchRejected();
    }

    @Test
    void shouldRejectUnresolvedActiveLeaseEvenAfterExpiry() {

        Long attemptId = jdbc.queryForObject(
                """
                INSERT INTO execution_attempts (
                    execution_id,
                    worker_id,
                    worker_instance_id,
                    attempt_number,
                    fencing_token,
                    status,
                    started_at,
                    completed_at
                )
                VALUES (
                    ?, ?, ?,
                    1,
                    1,
                    'FAILED',
                    ?, ?
                )
                RETURNING id
                """,

                Long.class,

                executionRowId,
                workerRegistryId,
                workerInstanceId,
                now.minusSeconds(120),
                now.minusSeconds(110)
        );

        assertNotNull(attemptId);

        jdbc.update(
                """
                UPDATE job_executions
                SET attempt_count = 1
                WHERE id = ?
                """,
                executionRowId
        );

        jdbc.update(
                """
                INSERT INTO execution_leases (
                    execution_id,
                    attempt_id,
                    worker_id,
                    worker_instance_id,
                    fencing_token,
                    status,
                    acquired_at,
                    renewed_at,
                    expires_at
                )
                VALUES (
                    ?, ?, ? , ?,
                    1,
                    'ACTIVE',
                    ?, ?, ?
                )
                """,

                executionRowId,
                attemptId,
                workerRegistryId,
                workerInstanceId,
                now.minusSeconds(120),
                now.minusSeconds(120),
                now.minusSeconds(90)
        );

        assertDispatchRejected();
    }

    @Test
    void shouldExcludeUnresolvedRevokedLeaseFromDiscoveryAndDispatch() {

        Long attemptId = jdbc.queryForObject(
                """
                INSERT INTO execution_attempts (
                    execution_id,
                    worker_id,
                    worker_instance_id,
                    attempt_number,
                    fencing_token,
                    status,
                    started_at,
                    completed_at
                )
                VALUES (
                    ?, ?, ?,
                    1,
                    1,
                    'FAILED',
                    ?, ?
                )
                RETURNING id
                """,

                Long.class,

                executionRowId,
                workerRegistryId,
                workerInstanceId,
                now.minusSeconds(120),
                now.minusSeconds(110)
        );

        assertNotNull(attemptId);

        jdbc.update(
                """
                UPDATE job_executions
                SET attempt_count = 1
                WHERE id = ?
                """,
                executionRowId
        );

        jdbc.update(
                """
                INSERT INTO execution_leases (
                    execution_id,
                    attempt_id,
                    worker_id,
                    worker_instance_id,
                    fencing_token,
                    status,
                    acquired_at,
                    renewed_at,
                    expires_at
                )
                VALUES (
                    ?, ?, ? , ?,
                    1,
                    'ACTIVE',
                    ?, ?, ?
                )
                """,

                executionRowId,
                attemptId,
                workerRegistryId,
                workerInstanceId,
                now.minusSeconds(120),
                now.minusSeconds(120),
                now.minusSeconds(90)
        );

        assertDispatchRejected();

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_leases

                        SET status = 'REVOKED',
                            released_at = clock_timestamp(),
                            release_reason = 'TEST_REVOCATION',
                            updated_at = GREATEST(
                                updated_at,
                                clock_timestamp()
                            ),
                            version = version + 1

                        WHERE execution_id = ?
                          AND status = 'ACTIVE'
                        """,

                        executionRowId
                )
        );

        assertFalse(
                discovery.discover(
                        100,
                        null
                ).candidates()
                        .stream()
                        .anyMatch(candidate ->
                                candidate.executionRowId()
                                        == executionRowId
                        )
        );

        assertDispatchRejected();

        assertTrue(
                dispatcher.dispatch(
                        dispatchRequest()
                ).isEmpty()
        );

        assertNoDispatchRecords();
    }

    @Test
    void shouldRejectExistingOpenIntentUntilExplicitlyClosed() {

        UUID event = createOutboxEvent();

        insertOpenIntent(
                event,
                now.minusSeconds(120),
                now.minusSeconds(60)
        );

        // The deadline has passed but the intent
        // remains durably OPEN.
        assertDispatchRejected();

        expireIntent(event);

        var eligible = eligibility.validate(
                dispatchRequest()
        ).orElseThrow();

        assertEquals(
                2,
                eligible.dispatchAllowance()
        );
    }

    @Test
    void shouldAccountForOutstandingWorkerIntentsAcrossExecutions() {

        long originalRow = executionRowId;

        UUID originalExecution = executionId;

        UUID otherExecution = UUID.randomUUID();

        Long otherRow = jdbc.queryForObject(
                """
                INSERT INTO job_executions (
                    execution_id,
                    job_id,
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
                    queued_at
                )
                SELECT
                    ?,
                    job_id,
                    'DEPENDENCY',
                    'QUEUED',
                    job_type,
                    priority,
                    payload,
                    timeout_seconds,
                    max_retries,
                    retry_delay_seconds,
                    scheduled_at,
                    available_at,
                    queued_at
                FROM job_executions
                WHERE id = ?
                RETURNING id
                """,

                Long.class,

                otherExecution,
                originalRow
        );

        assertNotNull(otherRow);

        UUID event;

        try {

            executionRowId = otherRow;

            executionId = otherExecution;

            event = createOutboxEvent();

            insertOpenIntent(
                    event,
                    now.minusSeconds(120),
                    now.minusSeconds(60)
            );

        } finally {

            executionRowId = originalRow;

            executionId = originalExecution;
        }

        // Worker capacity = 2.
        // Outstanding open assignment = 1.
        assertEquals(
                1,

                eligibility.validate(
                        dispatchRequest()
                ).orElseThrow()
                        .dispatchAllowance()
        );

        jdbc.update(
                """
                UPDATE workers
                SET active_jobs = 1
                WHERE id = ?
                """,
                workerRegistryId
        );

        // One active execution plus one open intent
        // consumes the full dispatch allowance.
        assertDispatchRejected();

        expireIntent(event);

        assertEquals(
                1,

                eligibility.validate(
                        dispatchRequest()
                ).orElseThrow()
                        .dispatchAllowance()
        );
    }

    private DistributedDispatchEligibilityService.DispatchRequest
    dispatchRequest() {

        return new DistributedDispatchEligibilityService.DispatchRequest(
                executionRowId,
                executionId,
                jobId,
                JobType.SIMULATION,
                0L,
                workerId,
                workerInstanceId
        );
    }

    private void assertDispatchRejected() {

        assertTrue(
                eligibility.validate(
                        dispatchRequest()
                ).isEmpty()
        );
    }

    private void expireIntent(UUID eventId) {

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE execution_assignment_intents
                        SET status = 'EXPIRED',
                            closed_at = ?,
                            close_reason = 'ASSIGNMENT_TIMEOUT',
                            updated_at = ?,
                            version = version + 1
                        WHERE event_id = ?
                          AND status = 'OPEN'
                        """,

                        now,
                        now,
                        eventId
                )
        );
    }


    @Test
    void shouldPersistAssignmentIntentAndOutboxWithSharedIdentity() {

        var result = dispatcher.dispatch(
                dispatchRequest()
        ).orElseThrow();

        UUID eventId = result.event().eventId();

        assertEquals(
                executionRowId,
                result.executionRowId()
        );

        assertEquals(
                workerRegistryId,
                result.workerRegistryId()
        );

        var intent = jdbc.queryForMap(
                """
                SELECT *
                FROM execution_assignment_intents
                WHERE event_id = ?
                """,

                eventId
        );

        assertEquals("OPEN", intent.get("status"));

        assertEquals(
                executionRowId,
                ((Number) intent.get("execution_row_id"))
                        .longValue()
        );

        assertEquals(
                workerRegistryId,
                ((Number) intent.get("worker_registry_id"))
                        .longValue()
        );

        assertEquals(
                workerInstanceId,
                intent.get("worker_instance_id")
        );

        assertEquals(
                "SIMULATION",
                intent.get("job_type")
        );

        assertEquals(
                0L,
                ((Number) intent.get(
                        "expected_execution_version"
                )).longValue()
        );

        assertNull(intent.get("closed_at"));

        assertNull(intent.get("close_reason"));

        var outbox = jdbc.queryForMap(
                """
                SELECT *
                FROM outbox_events
                WHERE event_id = ?
                """,

                eventId
        );

        assertEquals(
                eventId,
                outbox.get("event_id")
        );

        assertEquals(
                eventId,
                outbox.get("correlation_id")
        );

        assertEquals(
                "EXECUTION",
                outbox.get("aggregate_type")
        );

        assertEquals(
                executionId.toString(),
                outbox.get("aggregate_id")
        );

        assertEquals(
                "EXECUTION_ASSIGNMENT_REQUESTED",
                outbox.get("event_type")
        );

        assertEquals(
                1,
                ((Number) outbox.get("event_version"))
                        .intValue()
        );

        assertEquals(
                "taskmesh.assignments.v1",
                outbox.get("topic")
        );

        assertEquals(
                executionId.toString(),
                outbox.get("partition_key")
        );

        assertEquals(
                "PENDING",
                outbox.get("status")
        );

        assertEquals(
                0,
                ((Number) outbox.get("publish_attempts"))
                        .intValue()
        );

        assertEquals(
                10,
                ((Number) outbox.get("max_publish_attempts"))
                        .intValue()
        );

        assertNull(outbox.get("causation_id"));

        assertNull(outbox.get("published_at"));

        assertNull(outbox.get("claim_token"));

        assertEquals(
                1L,
                intentCount()
        );

        assertEquals(
                1L,
                assignmentOutboxCount()
        );
    }

    @Test
    void shouldPreserveExactWirePayloadAndDatabaseTimestamps() {

        jdbc.update(
                """
                UPDATE job_executions
                SET version = 7
                WHERE id = ?
                """,

                executionRowId
        );

        var request =
                new DistributedDispatchEligibilityService
                        .DispatchRequest(
                                executionRowId,
                                executionId,
                                jobId,
                                JobType.SIMULATION,
                                7L,
                                workerId,
                                workerInstanceId
                        );

        var result = dispatcher.dispatch(
                request
        ).orElseThrow();

        var event = result.event();

        var codec =
                new com.taskmesh.common.event.EventJsonCodec();

        assertEquals(
                Boolean.TRUE,

                jdbc.queryForObject(
                        """
                        SELECT
                            o.payload =
                                (CAST(? AS jsonb) -> 'payload')

                            AND o.headers =
                                '{"producer":"taskmesh-backend"}'::jsonb

                            AND i.expected_execution_version = 7

                            AND i.created_at = o.occurred_at

                            AND i.created_at = o.next_attempt_at

                            AND i.created_at = o.created_at

                            AND i.expires_at =
                                i.created_at + interval '60 seconds'

                            AND i.updated_at = i.created_at

                            AND i.version = 0

                        FROM outbox_events o

                        JOIN execution_assignment_intents i
                            ON i.event_id = o.event_id

                        WHERE o.event_id = ?
                        """,

                        Boolean.class,

                        codec.encode(event),

                        event.eventId()
                )
        );

        assertEquals(
                event.occurredAt().plusSeconds(60),
                result.expiresAt()
        );

        var storedExpiry = jdbc.queryForObject(
                """
                SELECT expires_at
                FROM execution_assignment_intents
                WHERE event_id = ?
                """,

                OffsetDateTime.class,

                event.eventId()
        );

        assertNotNull(storedExpiry);

        assertEquals(
                result.expiresAt(),
                storedExpiry.toInstant()
        );
    }

    @Test
    void shouldDispatchWithoutChangingExecutionOrWorkerOwnership() {

        var beforeWorker = jdbc.queryForMap(
                "SELECT * FROM workers WHERE id = ?",
                workerRegistryId
        );

        var beforeExecution = jdbc.queryForMap(
                "SELECT * FROM job_executions WHERE id = ?",
                executionRowId
        );

        assertTrue(
                dispatcher.dispatch(
                        dispatchRequest()
                ).isPresent()
        );

        assertEquals(
                beforeWorker,

                jdbc.queryForMap(
                        "SELECT * FROM workers WHERE id = ?",
                        workerRegistryId
                )
        );

        assertEquals(
                beforeExecution,

                jdbc.queryForMap(
                        "SELECT * FROM job_executions WHERE id = ?",
                        executionRowId
                )
        );

        for (String table : new String[]{
                "execution_attempts",
                "execution_leases",
                "worker_assignment_inbox",
                "worker_result_inbox",
                "audit_logs"
        }) {

            assertEquals(
                    0L,

                    jdbc.queryForObject(
                            "SELECT count(*) FROM " + table,
                            Long.class
                    ),

                    table
            );
        }

        assertEquals(
                1L,
                intentCount()
        );

        assertEquals(
                1L,
                assignmentOutboxCount()
        );
    }

    @Test
    void shouldPreventSequentialDuplicateDispatch() {

        var first = dispatcher.dispatch(
                dispatchRequest()
        ).orElseThrow();

        var duplicate = dispatcher.dispatch(
                dispatchRequest()
        );

        assertTrue(duplicate.isEmpty());

        assertEquals(
                1L,
                intentCount()
        );

        assertEquals(
                1L,
                assignmentOutboxCount()
        );

        assertEquals(
                first.event().eventId(),

                jdbc.queryForObject(
                        """
                        SELECT event_id
                        FROM execution_assignment_intents
                        WHERE execution_row_id = ?
                          AND status = 'OPEN'
                        """,

                        UUID.class,

                        executionRowId
                )
        );
    }

    @Test
    void shouldRejectStaleDispatchVersionWithoutCreatingRecords() {

        var request = dispatchRequest();

        jdbc.update(
                """
                UPDATE job_executions
                SET version = version + 1
                WHERE id = ?
                """,

                executionRowId
        );

        assertTrue(
                dispatcher.dispatch(request).isEmpty()
        );

        assertNoDispatchRecords();
    }

    @Test
    void shouldRejectRetiredWorkerIncarnationWithoutCreatingRecords() {

        var request = dispatchRequest();

        jdbc.update(
                """
                UPDATE workers
                SET instance_id = ?
                WHERE id = ?
                """,

                UUID.randomUUID(),

                workerRegistryId
        );

        assertTrue(
                dispatcher.dispatch(request).isEmpty()
        );

        assertNoDispatchRecords();
    }

    @Test
    void shouldRejectExhaustedWorkerWithoutCreatingRecords() {

        jdbc.update(
                """
                UPDATE workers
                SET active_jobs = max_concurrent_jobs
                WHERE id = ?
                """,

                workerRegistryId
        );

        assertTrue(
                dispatcher.dispatch(
                        dispatchRequest()
                ).isEmpty()
        );

        assertNoDispatchRecords();
    }

    @Test
    void shouldBlockExpiredOpenIntentUntilExplicitClosure() {

        UUID previousEvent = createOutboxEvent();

        insertOpenIntent(
                previousEvent,
                now.minusSeconds(120),
                now.minusSeconds(60)
        );

        assertTrue(
                dispatcher.dispatch(
                        dispatchRequest()
                ).isEmpty()
        );

        assertEquals(
                1L,
                intentCount()
        );

        assertEquals(
                1L,
                assignmentOutboxCount()
        );

        expireIntent(previousEvent);

        var replacement = dispatcher.dispatch(
                dispatchRequest()
        ).orElseThrow();

        assertNotEquals(
                previousEvent,
                replacement.event().eventId()
        );

        assertEquals(
                2L,
                intentCount()
        );

        assertEquals(
                2L,
                assignmentOutboxCount()
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM execution_assignment_intents
                        WHERE execution_row_id = ?
                          AND status = 'OPEN'
                        """,

                        Long.class,

                        executionRowId
                )
        );

        assertEquals(
                "EXPIRED",

                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM execution_assignment_intents
                        WHERE event_id = ?
                        """,

                        String.class,

                        previousEvent
                )
        );
    }

    private long intentCount() {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM execution_assignment_intents
                WHERE execution_row_id = ?
                """,

                Long.class,

                executionRowId
        );
    }

    private long assignmentOutboxCount() {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM outbox_events
                WHERE aggregate_type = 'EXECUTION'
                  AND aggregate_id = ?
                  AND event_type =
                      'EXECUTION_ASSIGNMENT_REQUESTED'
                """,

                Long.class,

                executionId.toString()
        );
    }

    private void assertNoDispatchRecords() {

        assertEquals(
                0L,
                intentCount()
        );

        assertEquals(
                0L,
                assignmentOutboxCount()
        );
    }


    @Test
    void shouldAuthorizeExactOpenAssignmentIntent() {

        var dispatched = dispatcher.dispatch(
                dispatchRequest()
        ).orElseThrow();

        UUID eventId = dispatched.event().eventId();

        var before = jdbc.queryForMap(
                """
                SELECT *
                FROM execution_assignment_intents
                WHERE event_id = ?
                """,
                eventId
        );

        assertTrue(
                authorization.lockOpen(
                        intentIdentity(eventId)
                )
        );

        assertEquals(
                before,

                jdbc.queryForMap(
                        """
                        SELECT *
                        FROM execution_assignment_intents
                        WHERE event_id = ?
                        """,
                        eventId
                )
        );
    }

    @Test
    void shouldRejectMissingAssignmentIntent() {

        UUID event = createOutboxEvent();

        assertFalse(
                authorization.lockOpen(
                        intentIdentity(event)
                )
        );

        assertEquals(0L, intentCount());
    }

    @Test
    void shouldRejectMismatchedAssignmentAuthorizationIdentity() {

        var result = dispatcher.dispatch(
                dispatchRequest()
        ).orElseThrow();

        UUID event = result.event().eventId();

        var mismatches = java.util.List.of(

                new DistributedAssignmentIntentAuthorizationService.Identity(
                        UUID.randomUUID(),
                        executionRowId,
                        workerRegistryId,
                        workerInstanceId,
                        JobType.SIMULATION,
                        0L
                ),

                new DistributedAssignmentIntentAuthorizationService.Identity(
                        event,
                        Long.MAX_VALUE,
                        workerRegistryId,
                        workerInstanceId,
                        JobType.SIMULATION,
                        0L
                ),

                new DistributedAssignmentIntentAuthorizationService.Identity(
                        event,
                        executionRowId,
                        Long.MAX_VALUE,
                        workerInstanceId,
                        JobType.SIMULATION,
                        0L
                ),

                new DistributedAssignmentIntentAuthorizationService.Identity(
                        event,
                        executionRowId,
                        workerRegistryId,
                        UUID.randomUUID(),
                        JobType.SIMULATION,
                        0L
                ),

                new DistributedAssignmentIntentAuthorizationService.Identity(
                        event,
                        executionRowId,
                        workerRegistryId,
                        workerInstanceId,
                        JobType.CHECKSUM,
                        0L
                ),

                new DistributedAssignmentIntentAuthorizationService.Identity(
                        event,
                        executionRowId,
                        workerRegistryId,
                        workerInstanceId,
                        JobType.SIMULATION,
                        1L
                )
        );

        for (var mismatch : mismatches) {

            assertFalse(
                    authorization.lockOpen(mismatch)
            );
        }

        assertTrue(
                authorization.lockOpen(
                        intentIdentity(event)
                )
        );
    }

    @Test
    void shouldRejectExpiredOpenAssignmentIntent() {

        UUID event = createOutboxEvent();

        insertOpenIntent(
                event,
                now.minusSeconds(120),
                now.minusSeconds(60)
        );

        assertFalse(
                authorization.lockOpen(
                        intentIdentity(event)
                )
        );

        assertEquals(
                "OPEN",
                intentStatus(event)
        );
    }

    @Test
    void shouldRejectClosedAndSupersededAssignmentIntent() {

        UUID previous = createOutboxEvent();

        insertOpenIntent(
                previous,
                now.minusSeconds(120),
                now.minusSeconds(60)
        );

        expireIntent(previous);

        var replacement = dispatcher.dispatch(
                dispatchRequest()
        ).orElseThrow();

        assertFalse(
                authorization.lockOpen(
                        intentIdentity(previous)
                )
        );

        assertTrue(
                authorization.lockOpen(
                        intentIdentity(
                                replacement.event().eventId()
                        )
                )
        );
    }

    @Test
    void shouldRejectFinalizationWithoutDurableOwnership() {

        var result = dispatcher.dispatch(
                dispatchRequest()
        ).orElseThrow();

        UUID event = result.event().eventId();

        var identity = intentIdentity(event);

        assertTrue(
                authorization.lockOpen(identity)
        );

        assertThrows(
                IllegalStateException.class,

                () -> authorization.markClaimed(
                        identity
                )
        );

        assertEquals(
                "OPEN",
                intentStatus(event)
        );
    }

    @Test
    void shouldFinalizeIntentWithExactDurableOwnership() {

        var result = dispatcher.dispatch(
                dispatchRequest()
        ).orElseThrow();

        UUID event = result.event().eventId();

        var identity = intentIdentity(event);

        assertTrue(
                authorization.lockOpen(identity)
        );

        establishAuthorizationOwnershipFixture(
                event
        );

        authorization.markClaimed(identity);

        var intent = jdbc.queryForMap(
                """
                SELECT *
                FROM execution_assignment_intents
                WHERE event_id = ?
                """,
                event
        );

        assertEquals(
                "CLAIMED",
                intent.get("status")
        );

        assertNotNull(
                intent.get("closed_at")
        );

        assertNull(
                intent.get("close_reason")
        );

        assertEquals(
                1L,

                ((Number) intent.get("version"))
                        .longValue()
        );

        assertFalse(
                authorization.lockOpen(identity)
        );

        assertThrows(
                IllegalStateException.class,

                () -> authorization.markClaimed(
                        identity
                )
        );
    }

    @Test
    void shouldRejectFinalizationAfterAssignmentDeadline() {

        UUID event = createOutboxEvent();

        insertOpenIntent(
                event,
                now.minusSeconds(120),
                now.minusSeconds(60)
        );

        establishAuthorizationOwnershipFixture(
                event
        );

        assertThrows(
                IllegalStateException.class,

                () -> authorization.markClaimed(
                        intentIdentity(event)
                )
        );

        assertEquals(
                "OPEN",
                intentStatus(event)
        );
    }

    private DistributedAssignmentIntentAuthorizationService.Identity
    intentIdentity(UUID event) {

        return new DistributedAssignmentIntentAuthorizationService.Identity(
                event,
                executionRowId,
                workerRegistryId,
                workerInstanceId,
                JobType.SIMULATION,
                0L
        );
    }

    private String intentStatus(UUID event) {

        return jdbc.queryForObject(
                """
                SELECT status
                FROM execution_assignment_intents
                WHERE event_id = ?
                """,
                String.class,
                event
        );
    }

    /*
     * Constructs schema-valid ownership state solely
     * for testing the finalization primitive.
     *
     * The real atomic claim coordinator is integrated
     * in the next development stage.
     */
    private void establishAuthorizationOwnershipFixture(
            UUID event
    ) {

        OffsetDateTime startedAt =
                jdbc.queryForObject(
                        "SELECT clock_timestamp()",
                        OffsetDateTime.class
                );

        assertNotNull(startedAt);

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
                    0,
                    ?, ?,
                    0,
                    0
                )
                """,

                event,
                executionId,
                jobId,
                workerId,
                workerInstanceId,
                event,
                startedAt
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers
                        SET active_jobs = 1,
                            version = version + 1
                        WHERE id = ?
                        """,
                        workerRegistryId
                )
        );

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE job_executions
                        SET status = 'RUNNING',
                            attempt_count = 1,
                            started_at = ?,
                            version = 1
                        WHERE id = ?
                        """,

                        startedAt,
                        executionRowId
                )
        );

        Long attemptId = jdbc.queryForObject(
                """
                INSERT INTO execution_attempts (
                    execution_id,
                    worker_id,
                    worker_instance_id,
                    attempt_number,
                    fencing_token,
                    status,
                    started_at,
                    assignment_event_id
                )
                VALUES (
                    ?, ?, ?,
                    1,
                    1,
                    'RUNNING',
                    ?, ?
                )
                RETURNING id
                """,

                Long.class,

                executionRowId,
                workerRegistryId,
                workerInstanceId,
                startedAt,
                event
        );

        assertNotNull(attemptId);

        assertEquals(
                1,

                jdbc.update(
                        """
                        INSERT INTO execution_leases (
                            execution_id,
                            attempt_id,
                            worker_id,
                            worker_instance_id,
                            fencing_token,
                            status,
                            acquired_at,
                            renewed_at,
                            expires_at
                        )
                        VALUES (
                            ?, ?, ?, ?,
                            1,
                            'ACTIVE',
                            ?, ?, ?
                        )
                        """,

                        executionRowId,
                        attemptId,
                        workerRegistryId,
                        workerInstanceId,
                        startedAt,
                        startedAt,
                        startedAt.plusSeconds(330)
                )
        );
    }

    private UUID createOutboxEvent() {

        UUID eventId = UUID.randomUUID();

        int inserted = jdbc.update(
                """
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
                    occurred_at,
                    status,
                    publish_attempts,
                    max_publish_attempts,
                    next_attempt_at
                )
                VALUES (
                    ?,
                    'EXECUTION',
                    ?,
                    'EXECUTION_ASSIGNMENT_REQUESTED',
                    1,
                    'taskmesh.assignments.v1',
                    ?,

                    jsonb_build_object(
                        'executionId', CAST(? AS text),
                        'jobId', CAST(? AS bigint),
                        'workerId', CAST(? AS text),
                        'workerInstanceId', CAST(? AS text),
                        'jobType', 'SIMULATION',
                        'expectedExecutionVersion', 0
                    ),

                    '{"producer":"taskmesh-backend"}'::jsonb,
                    ?,
                    ?,
                    'PENDING',
                    0,
                    10,
                    ?
                )
                """,

                eventId,

                executionId.toString(),

                executionId.toString(),

                executionId.toString(),

                jobId,

                workerId,

                workerInstanceId.toString(),

                eventId,

                now,

                now
        );

        assertEquals(1, inserted);

        return eventId;
    }

    private void insertOpenIntent(
            UUID eventId,
            OffsetDateTime createdAt,
            OffsetDateTime expiresAt
    ) {

        insertIntent(
                eventId,
                executionRowId,
                workerRegistryId,
                createdAt,
                expiresAt
        );
    }

    private void insertIntent(
            UUID eventId,
            long executionReference,
            long workerReference,
            OffsetDateTime createdAt,
            OffsetDateTime expiresAt
    ) {

        assertEquals(
                1,

                jdbc.update(
                        """
                        INSERT INTO execution_assignment_intents (
                            event_id,
                            execution_row_id,
                            worker_registry_id,
                            worker_instance_id,
                            job_type,
                            expected_execution_version,
                            expires_at,
                            created_at,
                            updated_at
                        )
                        VALUES (
                            ?, ?, ?, ?,
                            'SIMULATION',
                            0,
                            ?, ?, ?
                        )
                        """,

                        eventId,

                        executionReference,

                        workerReference,

                        workerInstanceId,

                        expiresAt,

                        createdAt,

                        createdAt
                )
        );
    }

    private void assertConstraint(
            String constraint,
            Runnable operation
    ) {

        var failure = assertThrows(
                DataIntegrityViolationException.class,
                operation::run
        );

        String message = failure
                .getMostSpecificCause()
                .getMessage();

        assertNotNull(message);

        assertTrue(
                message.contains(constraint),

                "Expected constraint: " + constraint
                + ", actual error: " + message
        );
    }
}
