package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.event.LifecycleEventService;

import com.taskmesh.backend.audit.AuditWriteService;
import com.taskmesh.backend.repository.JobExecutionRepository;

import com.taskmesh.backend.execution
        .DistributedExecutionLeaseRecoveryDiscoveryService.Candidate;

import com.taskmesh.backend.execution
        .DistributedWorkerCapacityReleaseService.Ownership;

import com.taskmesh.backend.execution
        .DistributedWorkerCapacityReleaseService.ReleaseMode;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;
import com.taskmesh.common.domain.EventType;
import com.taskmesh.common.domain.ExecutionStatus;

import jakarta.persistence.EntityManager;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Atomically recovers abandoned distributed execution
 * ownership after expiration of the durable lease.
 *
 * Global lock order:
 *
 * worker -> parent job -> execution -> intent
 * -> attempt -> lease.
 *
 * Existing durable result receipts take precedence
 * over abandoned ownership recovery.
 *
 * No runtime scheduler invokes this coordinator yet.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed",
        name = "enabled",
        havingValue = "true"
)
public class DistributedExecutionLeaseRecoveryService {

    private static final String ERROR_CODE =
            "LEASE_EXPIRED";

    private static final String ERROR_MESSAGE =
            "Execution ownership lease expired without a durable result";

    private final JdbcTemplate jdbc;

    private final EntityManager entityManager;

    private final JobExecutionRepository executions;

    private final AuditWriteService auditWriter;

    private final LifecycleEventService lifecycleEvents;

    private final DistributedWorkerCapacityReleaseService capacityRelease;

    public DistributedExecutionLeaseRecoveryService(
            JdbcTemplate jdbc,
            EntityManager entityManager,
            JobExecutionRepository executions,
            AuditWriteService auditWriter,
            LifecycleEventService lifecycleEvents,
            DistributedWorkerCapacityReleaseService capacityRelease
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.entityManager =
                Objects.requireNonNull(entityManager);

        this.executions =
                Objects.requireNonNull(executions);

        this.auditWriter =
                Objects.requireNonNull(auditWriter);

        this.lifecycleEvents =
                Objects.requireNonNull(lifecycleEvents);

        this.capacityRelease =
                Objects.requireNonNull(capacityRelease);
    }

    /**
     * Returns false only when recovery is rejected
     * before any ownership mutation occurs.
     *
     * Unexpected failures after mutation must
     * propagate and roll back the entire transaction.
     */
    @Transactional(
            isolation = Isolation.READ_COMMITTED
    )
    public boolean recover(Candidate candidate) {

        Objects.requireNonNull(candidate);

        String isolation = jdbc.queryForObject(
                "SHOW transaction_isolation",
                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Lease recovery requires READ_COMMITTED"
            );
        }

        /*
         * Lock the exact worker incarnation.
         *
         * Never decrement capacity belonging to
         * a replacement worker incarnation.
         */
        var workers = jdbc.queryForList(
                """
                SELECT active_jobs

                FROM workers

                WHERE id = ?
                  AND instance_id = ?

                FOR UPDATE
                """,

                Integer.class,

                candidate.workerRegistryId(),
                candidate.workerInstanceId()
        );

        if (workers.isEmpty()) {

            return false;
        }

        if (workers.size() != 1) {

            throw new IllegalStateException(
                    "Unexpected recovery worker count"
            );
        }

        /*
         * Parent job status does not prevent
         * recovery of existing execution ownership.
         */
        if (!lockOne(
                """
                SELECT id

                FROM jobs

                WHERE id = ?

                FOR UPDATE
                """,

                candidate.jobId()
        )) {

            return false;
        }

        if (!lockOne(
                """
                SELECT id

                FROM job_executions

                WHERE id = ?
                  AND execution_id = ?
                  AND job_id = ?

                  AND version = ?
                  AND status = ?

                  AND status IN (
                      'RUNNING',
                      'CANCEL_REQUESTED'
                  )

                  AND attempt_count = ?
                  AND started_at = ?

                FOR UPDATE
                """,

                candidate.executionRowId(),
                candidate.executionId(),
                candidate.jobId(),

                candidate.executionVersion(),
                candidate.executionStatus(),

                candidate.attemptNumber(),
                candidate.startedAt()
        )) {

            return false;
        }

        /*
         * Revalidate historical assignment
         * authorization before locking the attempt.
         *
         * A cancellation request may have advanced
         * the execution version after ownership.
         */
        if (!lockOne(
                """
                SELECT i.execution_row_id

                FROM execution_assignment_intents i

                JOIN job_executions e
                    ON e.id = i.execution_row_id

                WHERE i.event_id = ?
                  AND i.execution_row_id = ?
                  AND i.worker_registry_id = ?
                  AND i.worker_instance_id = ?
                  AND i.version = ?

                  AND i.status = 'CLAIMED'

                  AND i.closed_at IS NOT NULL
                  AND i.close_reason IS NULL

                  AND i.job_type = e.job_type

                  AND (
                      (
                          e.status = 'RUNNING'

                          AND i.expected_execution_version =
                              e.version - 1
                      )

                      OR

                      (
                          e.status = 'CANCEL_REQUESTED'

                          AND i.expected_execution_version <
                              e.version
                      )
                  )

                FOR UPDATE OF i
                """,

                candidate.assignmentEventId(),
                candidate.executionRowId(),
                candidate.workerRegistryId(),
                candidate.workerInstanceId(),
                candidate.intentVersion()
        )) {

            return false;
        }

        if (!lockOne(
                """
                SELECT id

                FROM execution_attempts

                WHERE id = ?
                  AND attempt_id = ?
                  AND execution_id = ?

                  AND worker_id = ?
                  AND worker_instance_id = ?

                  AND assignment_event_id = ?

                  AND attempt_number = ?
                  AND fencing_token = ?

                  AND started_at = ?
                  AND version = ?

                  AND status = 'RUNNING'
                  AND completed_at IS NULL

                FOR UPDATE
                """,

                candidate.attemptRowId(),
                candidate.attemptId(),
                candidate.executionRowId(),

                candidate.workerRegistryId(),
                candidate.workerInstanceId(),

                candidate.assignmentEventId(),

                candidate.attemptNumber(),
                candidate.fencingToken(),

                candidate.startedAt(),
                candidate.attemptVersion()
        )) {

            return false;
        }

        if (!lockOne(
                """
                SELECT id

                FROM execution_leases

                WHERE id = ?
                  AND lease_id = ?
                  AND execution_id = ?
                  AND attempt_id = ?

                  AND worker_id = ?
                  AND worker_instance_id = ?
                  AND fencing_token = ?

                  AND acquired_at = ?
                  AND expires_at = ?
                  AND version = ?

                  AND status = 'ACTIVE'
                  AND released_at IS NULL

                FOR UPDATE
                """,

                candidate.leaseRowId(),
                candidate.leaseId(),
                candidate.executionRowId(),
                candidate.attemptRowId(),

                candidate.workerRegistryId(),
                candidate.workerInstanceId(),
                candidate.fencingToken(),

                candidate.startedAt(),
                candidate.expiresAt(),
                candidate.leaseVersion()
        )) {

            return false;
        }

        /*
         * The authoritative recovery timestamp
         * must be obtained after all locks.
         */
        OffsetDateTime recoveredAt =
                Objects.requireNonNull(
                        jdbc.queryForObject(
                                "SELECT clock_timestamp()",
                                OffsetDateTime.class
                        )
                );

        if (recoveredAt.isBefore(candidate.expiresAt())) {

            return false;
        }

        /*
         * Worker result receipt uses the same
         * worker -> job -> execution lock order.
         *
         * A result that committed before recovery
         * acquired those locks must take precedence.
         */
        Boolean resultExists = jdbc.queryForObject(
                """
                SELECT EXISTS (

                    SELECT 1

                    FROM worker_result_inbox

                    WHERE attempt_id = ?
                )
                """,

                Boolean.class,

                candidate.attemptRowId()
        );

        if (Boolean.TRUE.equals(resultExists)) {

            return false;
        }

        if (workers.getFirst() <= 0) {

            throw new IllegalStateException(
                    "Expired ownership has no reserved worker capacity"
            );
        }

        JobExecution execution =
                entityManager.find(
                        JobExecution.class,
                        candidate.executionRowId()
                );

        if (execution == null) {

            throw new IllegalStateException(
                    "Locked execution disappeared"
            );
        }

        entityManager.refresh(execution);

        if (!Objects.equals(
                    execution.getExecutionId(),
                    candidate.executionId()
                )

                || !Objects.equals(
                    execution.getVersion(),
                    candidate.executionVersion()
                )

                || !execution.getStatus().name()
                    .equals(candidate.executionStatus())

                || execution.getAttemptCount()
                    != candidate.attemptNumber()) {

            throw new IllegalStateException(
                    "Locked recovery execution mismatch"
            );
        }

        Map<String, Object> previous =
                snapshot(execution);

        /*
         * All rejection checks are complete.
         *
         * From this point onward, unexpected
         * failures must roll back the transaction.
         */
        abandonAttempt(
                candidate,
                recoveredAt
        );

        boolean released = capacityRelease.tryRelease(

                new Ownership(
                        candidate.workerRegistryId(),
                        candidate.workerInstanceId(),
                        candidate.executionRowId(),
                        candidate.attemptRowId(),
                        candidate.fencingToken()
                ),

                ReleaseMode.EXPIRED
        );

        if (!released) {

            throw new IllegalStateException(
                    "Expired ownership capacity release failed"
            );
        }

        EventType eventType = transitionExecution(
                execution,
                recoveredAt.toInstant()
        );

        execution = executions.saveAndFlush(
                execution
        );

        if (execution.getVersion()
                != Math.addExact(
                        candidate.executionVersion(),
                        1L
                )) {

            throw new IllegalStateException(
                    "Recovery execution version mismatch"
            );
        }

        recordAudit(
                execution,
                candidate,
                eventType,
                previous,
                recoveredAt.toInstant()
        );

        lifecycleEvents.appendExecution(
                eventType,
                execution,
                recoveredAt.toInstant()
        );

        entityManager.flush();

        return true;
    }

    private void abandonAttempt(
            Candidate candidate,
            OffsetDateTime recoveredAt
    ) {

        long durationMs = Duration.between(
                candidate.startedAt().toInstant(),
                recoveredAt.toInstant()
        ).toMillis();

        if (durationMs < 0) {

            throw new IllegalStateException(
                    "Recovery timestamp precedes attempt start"
            );
        }

        int updated = jdbc.update(
                """
                UPDATE execution_attempts

                SET status = 'ABANDONED',

                    completed_at = ?,

                    duration_ms = ?,

                    result_payload = NULL,

                    error_code = ?,

                    error_message = ?,

                    updated_at = GREATEST(
                        updated_at,
                        CAST(? AS timestamptz)
                    ),

                    version = version + 1

                WHERE id = ?
                  AND version = ?
                  AND status = 'RUNNING'

                  AND assignment_event_id = ?
                  AND fencing_token = ?
                """,

                recoveredAt,
                durationMs,
                ERROR_CODE,
                ERROR_MESSAGE,
                recoveredAt,

                candidate.attemptRowId(),
                candidate.attemptVersion(),

                candidate.assignmentEventId(),
                candidate.fencingToken()
        );

        if (updated != 1) {

            throw new IllegalStateException(
                    "Locked attempt abandonment failed"
            );
        }
    }

    private static EventType transitionExecution(
            JobExecution execution,
            Instant recoveredAt
    ) {

        execution.setResultPayload(null);

        execution.setNextRetryAt(null);

        if (execution.getStatus()
                == ExecutionStatus.CANCEL_REQUESTED) {

            execution.transitionTo(
                    ExecutionStatus.CANCELLED
            );

            execution.setErrorMessage(
                    "CANCELLED: " + ERROR_MESSAGE
            );

            execution.setCompletedAt(recoveredAt);

            return EventType.EXECUTION_CANCELLED;
        }

        execution.transitionTo(
                ExecutionStatus.TIMED_OUT
        );

        execution.setErrorMessage(
                ERROR_CODE + ": " + ERROR_MESSAGE
        );

        boolean hasRemainingAttempts =
                ExecutionRetryEligibilityPolicy.hasRemainingAttempts(
                        execution.getAttemptCount(),
                        execution.getMaxRetries()
                );

        if (!hasRemainingAttempts) {

            execution.transitionTo(
                    ExecutionStatus.DEAD_LETTER
            );

            execution.setCompletedAt(recoveredAt);

            return EventType.EXECUTION_DEAD_LETTERED;
        }

        /*
         * TIMED_OUT remains nonterminal until
         * the retry coordinator schedules another
         * execution attempt.
         */
        execution.setCompletedAt(null);

        return EventType.EXECUTION_TIMED_OUT;
    }

    private void recordAudit(
            JobExecution execution,
            Candidate candidate,
            EventType eventType,
            Map<String, Object> previous,
            Instant recoveredAt
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(
                AuditActorType.SYSTEM
        );

        audit.setActorIdentifier(
                "taskmesh-distributed-recovery"
        );

        audit.setAction(eventType.name());

        audit.setResourceType("EXECUTION");

        audit.setResourceId(
                execution.getExecutionId().toString()
        );

        audit.setOutcome(
                execution.getStatus()
                        == ExecutionStatus.CANCELLED

                        ? AuditOutcome.SUCCESS
                        : AuditOutcome.FAILURE
        );

        audit.setDescription(
                "Abandoned distributed execution ownership recovered"
        );

        audit.setPreviousState(previous);

        audit.setNewState(
                snapshot(execution)
        );

        audit.setMetadata(
                Map.of(
                        "jobId",
                        candidate.jobId(),

                        "workerRegistryId",
                        candidate.workerRegistryId(),

                        "workerInstanceId",
                        candidate.workerInstanceId().toString(),

                        "assignmentEventId",
                        candidate.assignmentEventId().toString(),

                        "attemptId",
                        candidate.attemptRowId(),

                        "attemptNumber",
                        candidate.attemptNumber(),

                        "leaseId",
                        candidate.leaseId().toString(),

                        "fencingToken",
                        candidate.fencingToken(),

                        "recoveredAt",
                        recoveredAt.toString(),

                        "reason",
                        ERROR_CODE
                )
        );

        auditWriter.append(audit);
    }

    private boolean lockOne(
            String sql,
            Object... parameters
    ) {

        var rows = jdbc.queryForList(
                sql,
                Long.class,
                parameters
        );

        if (rows.size() > 1) {

            throw new IllegalStateException(
                    "Unexpected ownership lock row count"
            );
        }

        return rows.size() == 1;
    }

    private static Map<String, Object> snapshot(
            JobExecution execution
    ) {

        Map<String, Object> state =
                new LinkedHashMap<>();

        state.put(
                "status",
                execution.getStatus().name()
        );

        state.put(
                "attemptCount",
                execution.getAttemptCount()
        );

        state.put(
                "version",
                execution.getVersion()
        );

        state.put(
                "startedAt",
                timestamp(execution.getStartedAt())
        );

        state.put(
                "completedAt",
                timestamp(execution.getCompletedAt())
        );

        state.put(
                "nextRetryAt",
                timestamp(execution.getNextRetryAt())
        );

        state.put(
                "errorMessage",
                execution.getErrorMessage()
        );

        return state;
    }

    private static String timestamp(Instant instant) {

        return instant == null
                ? null
                : instant.toString();
    }
}
