package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.event.LifecycleEventService;

import com.taskmesh.backend.audit.AuditWriteService;
import com.taskmesh.backend.repository.JobExecutionRepository;

import com.taskmesh.backend.worker.presence
        .LiveWorkerCapacityReservationService;

import com.taskmesh.backend.execution
        .DistributedClaimEligibilityService.ClaimRequest;

import com.taskmesh.backend.execution
        .DistributedClaimEligibilityService.EligibleExecution;

import com.taskmesh.backend.execution
        .DistributedExecutionAttemptService.PersistedAttempt;

import com.taskmesh.backend.execution
        .DistributedExecutionLeaseService.PersistedLease;

import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Atomic distributed execution ownership coordinator.
 *
 * Not exposed through a scheduler or HTTP endpoint.
 *
 * Requires live worker presence infrastructure.
 *
 * Global lock order:
 *
 * worker -> parent job -> execution -> assignment intent
 * -> attempt -> lease -> assignment receipt.
 *
 * All durable ownership mutations participate in the
 * same transaction.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed",
        name = "enabled",
        havingValue = "true"
)
public class DistributedExecutionClaimService {

    public record CommittedClaim(
            EligibleExecution execution,
            PersistedAttempt attempt,
            PersistedLease lease,
            long executionVersion
    ) {}

    private final DistributedClaimEligibilityService eligibility;

    private final DistributedAssignmentIntentAuthorizationService
            intentAuthorization;

    private final LiveWorkerCapacityReservationService capacity;

    private final DistributedExecutionAttemptService attempts;

    private final DistributedExecutionLeaseService leases;

    private final JdbcTemplate jdbc;

    private final EntityManager entityManager;

    private final JobExecutionRepository executions;

    private final AuditWriteService auditWriter;

    private final LifecycleEventService lifecycleEvents;

    public DistributedExecutionClaimService(
            DistributedClaimEligibilityService eligibility,
            DistributedAssignmentIntentAuthorizationService intentAuthorization,
            LiveWorkerCapacityReservationService capacity,
            DistributedExecutionAttemptService attempts,
            DistributedExecutionLeaseService leases,
            JdbcTemplate jdbc,
            EntityManager entityManager,
            JobExecutionRepository executions,
            AuditWriteService auditWriter,
            LifecycleEventService lifecycleEvents
    ) {

        this.eligibility = eligibility;
        this.intentAuthorization = Objects.requireNonNull(
                intentAuthorization
        );
        this.capacity = capacity;
        this.attempts = attempts;
        this.leases = leases;
        this.jdbc = jdbc;
        this.entityManager = entityManager;
        this.executions = executions;
        this.auditWriter = auditWriter;
        this.lifecycleEvents = lifecycleEvents;
    }

    /**
     * Establishes distributed execution ownership.
     *
     * Empty results indicate rejection before durable
     * ownership mutations begin.
     *
     * Failures after reservation must propagate and
     * roll back the enclosing transaction.
     *
     * The result must not be delivered to a worker
     * until the enclosing transaction has committed.
     */
    @Transactional(
            isolation = Isolation.READ_COMMITTED
    )
    public Optional<CommittedClaim> claim(
            ClaimRequest request
    ) {

        Objects.requireNonNull(request);

        Optional<EligibleExecution> candidate =
                eligibility.validate(request);

        if (candidate.isEmpty()) {

            return Optional.empty();
        }

        EligibleExecution eligible =
                candidate.orElseThrow();

        // Eligibility validation has already acquired
        // the worker, parent job and execution locks.
        // Reject foreign or unresolved ownership
        // before reserving capacity or creating attempts.

        if (!canClaimDistributed(
                eligible.executionRowId()
        )) {

            return Optional.empty();
        }

        var intentIdentity =
                new DistributedAssignmentIntentAuthorizationService.Identity(
                        eligible.assignmentEventId(),
                        eligible.executionRowId(),
                        eligible.workerRegistryId(),
                        eligible.workerInstanceId(),
                        eligible.jobType(),
                        eligible.executionVersion()
                );

        // The worker, job and execution locks are
        // already held. Acquire the intent lock before
        // performing any durable ownership mutation.
        if (!intentAuthorization.lockOpen(intentIdentity)) {

            return Optional.empty();
        }

        // Revalidates current Redis presence while
        // the previously acquired worker lock is held.
        boolean reserved = capacity.tryReserve(
                eligible.workerId(),
                eligible.workerInstanceId(),
                eligible.jobType()
        );

        if (!reserved) {

            return Optional.empty();
        }

        // From this point onward, any unexpected
        // rejection must abort the transaction.
        PersistedAttempt attempt =
                attempts.create(eligible);

        PersistedLease lease =
                leases.establish(
                        eligible,
                        attempt
                );

        lockAndBindAssignment(
                eligible,
                attempt
        );

        JobExecution execution =
                entityManager.find(
                        JobExecution.class,
                        eligible.executionRowId()
                );

        if (execution == null) {

            throw new IllegalStateException(
                    "Claimed execution disappeared"
            );
        }

        // Refresh to avoid a stale managed entity
        // after the preceding JDBC-based locking.
        entityManager.refresh(execution);

        validateExecution(
                execution,
                eligible
        );

        Map<String, Object> previous =
                snapshot(execution);

        execution.setExecutionEngine(
                ExecutionEngine.DISTRIBUTED
        );

        execution.transitionTo(
                ExecutionStatus.RUNNING
        );

        execution.setStartedAt(
                attempt.startedAt()
        );

        execution.setAttemptCount(
                attempt.attemptNumber()
        );

        execution = executions.saveAndFlush(
                execution
        );

        long expectedVersion = Math.addExact(
                eligible.executionVersion(),
                1L
        );

        if (execution.getVersion()
                != expectedVersion) {

            throw new IllegalStateException(
                    "Distributed claim execution version mismatch"
            );
        }

        recordAudit(
                execution,
                eligible,
                attempt,
                lease,
                previous
        );

        lifecycleEvents.appendExecution(
                EventType.EXECUTION_STARTED,
                execution,
                attempt.startedAt()
        );

        requireRemainingExecutionBudget(
                eligible,
                attempt,
                lease
        );

        // Finalize the exact intent in the same
        // transaction as all ownership mutations.
        //
        // If its deadline elapsed during the claim,
        // finalization fails and everything rolls back.
        intentAuthorization.markClaimed(intentIdentity);

        return Optional.of(
                new CommittedClaim(
                        eligible,
                        attempt,
                        lease,
                        execution.getVersion()
                )
        );
    }

    private boolean canClaimDistributed(
            long executionRowId
    ) {

        Boolean eligible = jdbc.queryForObject(
                """
                SELECT EXISTS (

                    SELECT 1

                    FROM job_executions e

                    WHERE e.id = ?

                      AND (

                          e.execution_engine =
                              'DISTRIBUTED'

                          OR (

                              e.execution_engine IS NULL

                              AND e.attempt_count = 0
                          )
                      )
                )
                """,

                Boolean.class,

                executionRowId
        );

        return Boolean.TRUE.equals(eligible);
    }

    private void lockAndBindAssignment(
            EligibleExecution eligible,
            PersistedAttempt attempt
    ) {

        var assignment = jdbc.queryForList(
                """
                SELECT event_id
                FROM worker_assignment_inbox
                WHERE event_id = ?
                  AND event_version = 1
                  AND execution_id = ?
                  AND job_id = ?
                  AND worker_id = ?
                  AND worker_instance_id = ?
                  AND job_type = ?
                  AND expected_execution_version = ?
                  AND status = 'PENDING'
                  AND obsolete_reason IS NULL
                FOR UPDATE
                """,

                UUID.class,

                eligible.assignmentEventId(),
                eligible.executionId(),
                eligible.jobId(),
                eligible.workerId(),
                eligible.workerInstanceId(),
                eligible.jobType().name(),
                eligible.executionVersion()
        );

        if (assignment.size() != 1) {

            throw new IllegalStateException(
                    "Distributed claim assignment revalidation failed"
            );
        }

        int bound = jdbc.update(
                """
                UPDATE execution_attempts
                SET assignment_event_id = ?,
                    updated_at = GREATEST(
                        updated_at,
                        clock_timestamp()
                    ),
                    version = version + 1
                WHERE id = ?
                  AND execution_id = ?
                  AND worker_id = ?
                  AND worker_instance_id = ?
                  AND fencing_token = ?
                  AND status = 'RUNNING'
                  AND assignment_event_id IS NULL
                """,

                eligible.assignmentEventId(),
                attempt.attemptRowId(),
                eligible.executionRowId(),
                eligible.workerRegistryId(),
                eligible.workerInstanceId(),
                attempt.fencingToken()
        );

        if (bound != 1) {

            throw new IllegalStateException(
                    "Distributed claim assignment binding failed"
            );
        }
    }

    private static void validateExecution(
            JobExecution execution,
            EligibleExecution eligible
    ) {

        if (!Objects.equals(
                    execution.getExecutionId(),
                    eligible.executionId()
                )

                || !Objects.equals(
                    execution.getJobId(),
                    eligible.jobId()
                )

                || execution.getStatus()
                    != ExecutionStatus.QUEUED

                || execution.getVersion()
                    != eligible.executionVersion()

                || execution.getJobType()
                    != eligible.jobType()

                || execution.getTimeoutSeconds()
                    != eligible.timeoutSeconds()

                || execution.getAttemptCount()
                    != eligible.nextAttemptNumber() - 1

                || execution.getAttemptCount()
                    >= execution.getMaxRetries() + 1) {

            throw new IllegalStateException(
                    "Distributed claim execution revalidation failed"
            );
        }
    }

    private void recordAudit(
            JobExecution execution,
            EligibleExecution eligible,
            PersistedAttempt attempt,
            PersistedLease lease,
            Map<String, Object> previous
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(
                AuditActorType.SYSTEM
        );

        audit.setActorIdentifier(
                "taskmesh-distributed-executor"
        );

        audit.setAction(
                "EXECUTION_STARTED"
        );

        audit.setResourceType(
                "EXECUTION"
        );

        audit.setResourceId(
                execution.getExecutionId().toString()
        );

        audit.setOutcome(
                AuditOutcome.SUCCESS
        );

        audit.setDescription(
                "Distributed execution ownership established"
        );

        audit.setPreviousState(previous);

        audit.setNewState(
                snapshot(execution)
        );

        audit.setMetadata(
                Map.of(
                        "jobId",
                        eligible.jobId(),

                        "workerId",
                        eligible.workerId(),

                        "workerInstanceId",
                        eligible.workerInstanceId().toString(),

                        "assignmentEventId",
                        eligible.assignmentEventId().toString(),

                        "attemptId",
                        attempt.attemptRowId(),

                        "attemptNumber",
                        attempt.attemptNumber(),

                        "fencingToken",
                        attempt.fencingToken(),

                        "leaseId",
                        lease.leaseId().toString()
                )
        );

        auditWriter.append(audit);

        entityManager.flush();
    }

    private void requireRemainingExecutionBudget(
            EligibleExecution eligible,
            PersistedAttempt attempt,
            PersistedLease lease
    ) {

        Boolean valid = jdbc.queryForObject(
                """
                SELECT clock_timestamp()
                    < LEAST(
                        CAST(? AS timestamptz),
                        CAST(? AS timestamptz)
                    )
                """,

                Boolean.class,

                java.time.OffsetDateTime.ofInstant(
                        attempt.startedAt().plusSeconds(
                                eligible.timeoutSeconds()
                        ),
                        java.time.ZoneOffset.UTC
                ),

                java.time.OffsetDateTime.ofInstant(
                        lease.expiresAt(),
                        java.time.ZoneOffset.UTC
                )
        );

        if (!Boolean.TRUE.equals(valid)) {

            throw new IllegalStateException(
                    "Distributed claim execution budget exhausted"
            );
        }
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
                "queuedAt",
                timestamp(execution.getQueuedAt())
        );

        state.put(
                "startedAt",
                timestamp(execution.getStartedAt())
        );

        state.put(
                "version",
                execution.getVersion()
        );

        return state;
    }

    private static String timestamp(
            Instant value
    ) {

        return value == null
                ? null
                : value.toString();
    }
}
