package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.event.LifecycleEventService;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.repository.AuditLogRepository;
import com.taskmesh.backend.repository.JobExecutionRepository;

import com.taskmesh.common.domain.*;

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

    public ExecutionLifecycleService(
            LifecycleEventService lifecycleEvents,
            EntityManager entityManager,
            JobExecutionRepository executionRepository,
            AuditLogRepository auditRepository
    ) {

        this.entityManager = entityManager;
        this.executionRepository = executionRepository;
        this.auditRepository = auditRepository;
        this.lifecycleEvents = lifecycleEvents;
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
                || execution.getAvailableAt().isAfter(now)
                || execution.getQueuedAt() == null
                || execution.getQueuedAt().isAfter(now)
                || !hasAttemptCapacity(execution)) {

            return Optional.empty();
        }

        Map<String, Object> previous = snapshot(execution);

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

    private boolean hasAttemptCapacity(
            JobExecution execution
    ) {

        return execution.getAttemptCount()
                < execution.getMaxRetries() + 1;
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
                action.equals("EXECUTION_QUEUED")
                        ? execution.getQueuedAt()
                        : execution.getStartedAt()
        );
    }
}
