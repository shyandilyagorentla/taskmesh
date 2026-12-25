package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.event.LifecycleEventService;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.repository.AuditLogRepository;
import com.taskmesh.backend.repository.JobExecutionRepository;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.JobHandlerException;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Service
public class ExecutionLifecycleService {

    private final EntityManager entityManager;

    private final JobExecutionRepository executionRepository;

    private final AuditLogRepository auditRepository;

    private final LifecycleEventService lifecycleEvents;

    private final ExecutionQueueAdmissionPolicy admission;

    public ExecutionLifecycleService(
            LifecycleEventService lifecycleEvents,
            EntityManager entityManager,
            JobExecutionRepository executionRepository,
            AuditLogRepository auditRepository,
            ExecutionQueueAdmissionPolicy admission
    ) {

        this.entityManager = entityManager;
        this.executionRepository = executionRepository;
        this.auditRepository = auditRepository;
        this.lifecycleEvents = lifecycleEvents;

        this.admission = java.util.Objects.requireNonNull(admission);
    }

    public record ClaimedExecution(
            Long id,
            UUID executionId,
            Long jobId,
            JobType jobType,
            JobPriority priority,
            Map<String, Object> payload,
            int timeoutSeconds,
            int attemptNumber,
            int maxRetries,
            int retryDelaySeconds,
            Instant startedAt,
            Long version
    ) {
    }

    @Transactional
    public boolean enqueue(
            Long jobId,
            Long executionId,
            Instant referenceTime
    ) {

        Instant now = referenceTime
                .truncatedTo(ChronoUnit.MICROS);

        JobExecution execution = lockEligibleExecution(
                jobId,
                executionId
        );

        if (execution == null
                || execution.getStatus()
                    != ExecutionStatus.SCHEDULED
                || execution.getAvailableAt().isAfter(now)
                || !hasAttemptCapacity(execution)) {

            return false;
        }

        // Preserve the scheduled execution when
        // durable queue admission is unavailable.

        if (!admission.tryAdmit()) {

            return false;
        }

        Map<String, Object> previous = snapshot(execution);

        execution.transitionTo(ExecutionStatus.QUEUED);

        execution.setQueuedAt(now);

        executionRepository.saveAndFlush(execution);

        recordAudit(
                execution,
                "EXECUTION_QUEUED",
                previous
        );

        return true;
    }

    /**
     * Persists a retry timestamp for a failed local execution.
     *
     * Scheduling does not consume another attempt.
     * The persisted retry timestamp is never resampled.
     */
    @Transactional
    public boolean scheduleRetry(
            Long jobId,
            Long executionId,
            Instant referenceTime
    ) {

        return scheduleRetry(
                jobId,
                executionId,
                referenceTime,
                null
        );
    }

    @Transactional
    public boolean scheduleRetry(
            Long jobId,
            Long executionId,
            Instant referenceTime,
            Long expectedVersion
    ) {

        Instant now = java.util.Objects
                .requireNonNull(referenceTime)
                .truncatedTo(ChronoUnit.MICROS);

        JobExecution execution = lockEligibleExecution(
                jobId,
                executionId
        );

        if (execution == null

                || (expectedVersion != null

                    && !java.util.Objects.equals(
                            expectedVersion,
                            execution.getVersion()
                    ))

                || execution.getExecutionEngine()
                    != ExecutionEngine.LOCAL

                || execution.getAttemptCount() < 1

                || execution.getStartedAt() == null

                || execution.getStartedAt().isAfter(now)

                || execution.getCompletedAt() != null

                || execution.getCancellationRequestedAt() != null

                || execution.getResultPayload() != null

                || execution.getNextRetryAt() != null

                || !hasAttemptCapacity(execution)

                || !canClaimLocally(execution)) {

            return false;
        }

        JobHandlerException.Code failureCode =
                retryableLocalFailure(execution);

        if (failureCode == null

                || !ExecutionRetryEligibilityPolicy.canRetry(
                        failureCode,
                        execution.getAttemptCount(),
                        execution.getMaxRetries()
                )) {

            return false;
        }

        ExecutionRetryConfiguration configuration =
                new ExecutionRetryConfiguration(

                        execution.getRetryStrategy(),

                        execution.getMaxRetries(),

                        execution.getRetryDelaySeconds(),

                        execution.getRetryMaxDelaySeconds(),

                        execution.getRetryJitterPercent()
                );

        Instant retryAt =
                ExecutionRetryTimestampPolicy.nextRetryAt(
                        configuration,
                        execution.getAttemptCount(),
                        now
                );

        Map<String, Object> previous =
                snapshot(execution);

        execution.transitionTo(
                ExecutionStatus.RETRY_SCHEDULED
        );

        execution.setNextRetryAt(retryAt);

        execution.setAvailableAt(retryAt);

        executionRepository.saveAndFlush(execution);

        recordAudit(
                execution,
                "EXECUTION_RETRY_SCHEDULED",
                previous,
                now
        );

        return true;
    }

    private static JobHandlerException.Code retryableLocalFailure(
            JobExecution execution
    ) {

        String error = execution.getErrorMessage();

        if (error == null) {

            return null;
        }

        if (execution.getStatus() == ExecutionStatus.FAILED

                && error.startsWith("TRANSIENT_FAILURE:")) {

            return JobHandlerException.Code.TRANSIENT_FAILURE;
        }

        if (execution.getStatus() == ExecutionStatus.TIMED_OUT

                && error.startsWith("TIMED_OUT:")) {

            return JobHandlerException.Code.TIMED_OUT;
        }

        return null;
    }

    /**
     * Returns a due local retry to the execution queue.
     *
     * The parent job and execution are locked before
     * eligibility is revalidated.
     *
     * Requeuing does not consume an execution attempt.
     * Attempt count increases only on successful claim.
     */
    @Transactional
    public boolean requeueRetry(
            Long jobId,
            Long executionId,
            Instant referenceTime
    ) {

        return requeueRetry(
                jobId,
                executionId,
                referenceTime,
                null
        );
    }

    @Transactional
    public boolean requeueRetry(
            Long jobId,
            Long executionId,
            Instant referenceTime,
            Long expectedVersion
    ) {

        Instant now = java.util.Objects
                .requireNonNull(referenceTime)
                .truncatedTo(ChronoUnit.MICROS);

        JobExecution execution = lockEligibleExecution(
                jobId,
                executionId
        );

        if (execution == null

                || (expectedVersion != null

                    && !java.util.Objects.equals(
                            expectedVersion,
                            execution.getVersion()
                    ))

                || execution.getStatus()
                    != ExecutionStatus.RETRY_SCHEDULED

                || execution.getExecutionEngine()
                    != ExecutionEngine.LOCAL

                || execution.getAttemptCount() < 1

                || execution.getStartedAt() == null

                || execution.getStartedAt().isAfter(now)

                || execution.getCompletedAt() != null

                || execution.getCancellationRequestedAt() != null

                || execution.getResultPayload() != null

                || !hasAttemptCapacity(execution)

                || !canClaimLocally(execution)

                || !ExecutionRetryTimestampPolicy.isDue(
                        execution.getNextRetryAt(),
                        execution.getAvailableAt(),
                        now
                )) {

            return false;
        }

        // A full queue must not consume an attempt
        // or alter the persisted retry timestamp.

        if (!admission.tryAdmit()) {

            return false;
        }

        Map<String, Object> previous =
                snapshot(execution);

        execution.transitionTo(
                ExecutionStatus.QUEUED
        );

        execution.setQueuedAt(now);

        execution.setStartedAt(null);

        execution.setCompletedAt(null);

        execution.setNextRetryAt(null);

        execution.setResultPayload(null);

        execution.setErrorMessage(null);

        executionRepository.saveAndFlush(execution);

        recordAudit(
                execution,
                "EXECUTION_QUEUED",
                previous,
                now
        );

        return true;
    }

    @Transactional
    public Optional<ClaimedExecution> claim(
            Long jobId,
            Long executionId,
            Instant referenceTime
    ) {

        Instant now = referenceTime
                .truncatedTo(ChronoUnit.MICROS);

        JobExecution execution = lockEligibleExecution(
                jobId,
                executionId
        );

        if (execution == null
                || execution.getStatus()
                    != ExecutionStatus.QUEUED
                || !canClaimLocally(execution)
                || execution.getAvailableAt().isAfter(now)
                || execution.getQueuedAt() == null
                || execution.getQueuedAt().isAfter(now)
                || !hasAttemptCapacity(execution)) {

            return Optional.empty();
        }

        Map<String, Object> previous = snapshot(execution);

        execution.setExecutionEngine(
                ExecutionEngine.LOCAL
        );

        execution.transitionTo(ExecutionStatus.RUNNING);

        execution.setStartedAt(now);

        execution.setAttemptCount(
                Math.addExact(
                        execution.getAttemptCount(),
                        1
                )
        );

        executionRepository.saveAndFlush(execution);

        recordAudit(
                execution,
                "EXECUTION_STARTED",
                previous
        );

        return Optional.of(
                new ClaimedExecution(
                        execution.getId(),
                        execution.getExecutionId(),
                        execution.getJobId(),
                        execution.getJobType(),
                        execution.getPriority(),
                        Collections.unmodifiableMap(
                                new LinkedHashMap<>(
                                        execution.getPayload()
                                )
                        ),
                        execution.getTimeoutSeconds(),
                        execution.getAttemptCount(),
                        execution.getMaxRetries(),
                        execution.getRetryDelaySeconds(),
                        execution.getStartedAt(),
                        execution.getVersion()
                )
        );
    }

    private JobExecution lockEligibleExecution(
            Long jobId,
            Long executionId
    ) {

        // Consistent lock ordering:
        // Parent job first, execution second.
        Job job = entityManager.find(
                Job.class,
                jobId,
                LockModeType.PESSIMISTIC_WRITE
        );

        if (job == null
                || job.getStatus() != JobStatus.ACTIVE) {

            return null;
        }

        JobExecution execution = entityManager.find(
                JobExecution.class,
                executionId,
                LockModeType.PESSIMISTIC_WRITE
        );

        if (execution == null
                || !jobId.equals(execution.getJobId())) {

            return null;
        }

        return execution;
    }

    private boolean canClaimLocally(
            JobExecution execution
    ) {

        ExecutionEngine engine =
                execution.getExecutionEngine();

        if (engine == ExecutionEngine.DISTRIBUTED) {

            return false;
        }

        if (engine == null
                && execution.getAttemptCount() != 0) {

            // Never infer ownership for an unresolved
            // historical execution.
            return false;
        }

        // Called while the parent job and execution
        // are locked. Existing distributed ownership
        // evidence must never be bypassed.

        Object eligible = entityManager.createNativeQuery(
                """
                SELECT

                    NOT EXISTS (

                        SELECT 1

                        FROM execution_attempts a

                        WHERE a.execution_id = :id
                    )

                    AND NOT EXISTS (

                        SELECT 1

                        FROM execution_assignment_intents i

                        WHERE i.execution_row_id = :id

                          AND i.status = 'OPEN'
                    )
                """
        ).setParameter(
                "id",
                execution.getId()
        ).getSingleResult();

        return Boolean.TRUE.equals(eligible);
    }

    private boolean hasAttemptCapacity(
            JobExecution execution
    ) {

        return ExecutionRetryEligibilityPolicy
                .hasRemainingAttempts(
                        execution.getAttemptCount(),
                        execution.getMaxRetries()
                );
    }

    private static Map<String, Object> snapshot(
            JobExecution execution
    ) {

        Map<String, Object> state = new LinkedHashMap<>();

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
                "availableAt",
                timestamp(execution.getAvailableAt())
        );

        state.put(
                "nextRetryAt",
                timestamp(execution.getNextRetryAt())
        );

        state.put(
                "executionEngine",
                execution.getExecutionEngine() == null
                        ? null
                        : execution.getExecutionEngine().name()
        );

        state.put(
                "version",
                execution.getVersion()
        );

        return state;
    }

    private static String timestamp(Instant value) {

        return value == null
                ? null
                : value.toString();
    }

    private void recordAudit(
            JobExecution execution,
            String action,
            Map<String, Object> previous
    ) {

        recordAudit(
                execution,
                action,
                previous,
                action.equals("EXECUTION_QUEUED")
                        ? execution.getQueuedAt()
                        : execution.getStartedAt()
        );
    }

    private void recordAudit(
            JobExecution execution,
            String action,
            Map<String, Object> previous,
            Instant occurredAt
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.SYSTEM);
        audit.setActorIdentifier("taskmesh-local-executor");

        audit.setAction(action);
        audit.setResourceType("EXECUTION");

        audit.setResourceId(
                execution.getExecutionId().toString()
        );

        audit.setOutcome(AuditOutcome.SUCCESS);

        audit.setDescription(
                "Internal execution lifecycle transition"
        );

        audit.setPreviousState(previous);
        audit.setNewState(snapshot(execution));

        audit.setMetadata(
                Map.of("jobId", execution.getJobId())
        );

        auditRepository.save(audit);

        lifecycleEvents.appendExecution(
                EventType.valueOf(action),
                execution,
                occurredAt
        );
    }
}
