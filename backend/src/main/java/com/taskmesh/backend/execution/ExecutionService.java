package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.event.LifecycleEventService;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.AuditLogRepository;
import com.taskmesh.backend.repository.JobExecutionRepository;

import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;

import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static com.taskmesh.backend.execution.ExecutionDtos.*;

@Service
public class ExecutionService {

    private final JobExecutionRepository executionRepository;

    private final AppUserRepository userRepository;

    private final AuditLogRepository auditRepository;

    private final LifecycleEventService lifecycleEvents;

    private final EntityManager entityManager;

    public ExecutionService(
            LifecycleEventService lifecycleEvents,
            JobExecutionRepository executionRepository,
            AppUserRepository userRepository,
            AuditLogRepository auditRepository,
            EntityManager entityManager
    ) {

        this.executionRepository = executionRepository;
        this.userRepository = userRepository;
        this.auditRepository = auditRepository;
        this.lifecycleEvents = lifecycleEvents;
        this.entityManager = entityManager;
    }

    @Transactional
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public ExecutionResponse trigger(Long jobId) {

        AppUser actor = currentActor();

        requireWritePermission(actor);

        Job job = findJob(actor, jobId, true);

        if (job.getStatus() != JobStatus.ACTIVE) {

            throw ExecutionApiException.invalidJobStatus();
        }

        Instant now = currentTime();

        JobExecution execution = new JobExecution();

        execution.setJobId(job.getId());
        execution.setScheduleId(null);
        execution.setTriggeredBy(actor.getId());

        execution.setTriggerType(TriggerType.MANUAL);

        execution.setJobType(job.getJobType());
        execution.setPriority(job.getPriority());
        execution.setPayload(job.getPayload());

        execution.setTimeoutSeconds(
                job.getTimeoutSeconds()
        );

        execution.setMaxRetries(
                job.getMaxRetries()
        );

        execution.setRetryDelaySeconds(
                job.getRetryDelaySeconds()
        );

        execution.setRetryStrategy(
                job.getRetryStrategy()
        );

        execution.setRetryMaxDelaySeconds(
                job.getRetryMaxDelaySeconds()
        );

        execution.setRetryJitterPercent(
                job.getRetryJitterPercent()
        );

        execution.setScheduledAt(now);
        execution.setAvailableAt(now);
        execution.setAttemptCount(0);

        JobExecution saved =
                executionRepository.saveAndFlush(execution);

        recordAudit(
                actor,
                saved,
                "EXECUTION_CREATED",
                null,
                snapshot(saved)
        );

        return toResponse(saved);
    }

    @Transactional(readOnly = true)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR', 'VIEWER')")
    public ExecutionResponse getById(UUID executionId) {

        AppUser actor = currentActor();

        JobExecution execution = findExecution(executionId);

        requireExecutionAccess(actor, execution, false);

        return toResponse(execution);
    }

    @Transactional(readOnly = true)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR', 'VIEWER')")
    public ExecutionPageResponse list(
            Long jobId,
            ExecutionStatus status,
            int page,
            int size
    ) {

        AppUser actor = currentActor();

        findJob(actor, jobId, false);

        if (page < 0 || page > 100000
                || size < 1 || size > 100) {

            throw ExecutionApiException.invalidQuery();
        }

        PageRequest pageable = PageRequest.of(
                page,
                size,
                Sort.by(
                        Sort.Direction.DESC,
                        "createdAt",
                        "id"
                )
        );

        Page<JobExecution> executions = status == null
                ? executionRepository.findByJobId(
                        jobId,
                        pageable
                )
                : executionRepository.findByJobIdAndStatus(
                        jobId,
                        status,
                        pageable
                );

        return new ExecutionPageResponse(
                executions.getContent()
                        .stream()
                        .map(ExecutionService::toResponse)
                        .toList(),
                executions.getNumber(),
                executions.getSize(),
                executions.getTotalElements(),
                executions.getTotalPages(),
                executions.isFirst(),
                executions.isLast()
        );
    }

    @Transactional
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public ExecutionResponse cancel(
            UUID executionId,
            CancelExecutionRequest request
    ) {

        AppUser actor = currentActor();

        requireWritePermission(actor);

        JobExecution execution = findExecution(executionId);

        // Consistent locking order:
        // Parent job first, execution second.
        requireExecutionAccess(actor, execution, true);

        entityManager.refresh(
                execution,
                LockModeType.PESSIMISTIC_WRITE
        );

        if (!Objects.equals(
                execution.getVersion(),
                request.expectedVersion()
        )) {

            throw ExecutionApiException.staleVersion();
        }

        if (execution.getStatus() != ExecutionStatus.SCHEDULED

                && execution.getStatus()
                    != ExecutionStatus.QUEUED

                && execution.getStatus()
                    != ExecutionStatus.FAILED

                && execution.getStatus()
                    != ExecutionStatus.TIMED_OUT

                && execution.getStatus()
                    != ExecutionStatus.RETRY_SCHEDULED) {

            throw ExecutionApiException.invalidTransition();
        }

        Map<String, Object> previous = snapshot(execution);

        Instant now = currentTime();

        execution.transitionTo(
                ExecutionStatus.CANCELLED
        );

        execution.setCancellationRequestedAt(now);

        execution.setCompletedAt(now);

        // A cancelled execution must never retain
        // an active retry timestamp.
        execution.setNextRetryAt(null);

        JobExecution saved =
                executionRepository.saveAndFlush(execution);

        recordAudit(
                actor,
                saved,
                "EXECUTION_CANCELLED",
                previous,
                snapshot(saved)
        );

        return toResponse(saved);
    }

    private JobExecution findExecution(UUID executionId) {

        return executionRepository
                .findByExecutionId(executionId)
                .orElseThrow(
                        ExecutionApiException::notFound
                );
    }

    private Job findJob(
            AppUser actor,
            Long jobId,
            boolean lock
    ) {

        Job job = lock
                ? entityManager.find(
                        Job.class,
                        jobId,
                        LockModeType.PESSIMISTIC_WRITE
                )
                : entityManager.find(
                        Job.class,
                        jobId
                );

        if (job == null
                || (actor.getRole() != UserRole.ADMIN
                    && !actor.getId().equals(
                            job.getCreatedBy()
                    ))) {

            throw ExecutionApiException.jobNotFound();
        }

        return job;
    }

    private void requireExecutionAccess(
            AppUser actor,
            JobExecution execution,
            boolean lock
    ) {

        try {

            findJob(
                    actor,
                    execution.getJobId(),
                    lock
            );

        } catch (ExecutionApiException exception) {

            throw ExecutionApiException.notFound();
        }
    }

    private AppUser currentActor() {

        var authentication = SecurityContextHolder
                .getContext()
                .getAuthentication();

        if (!(authentication
                instanceof JwtAuthenticationToken jwt)
                || !jwt.isAuthenticated()) {

            throw ExecutionApiException.forbidden();
        }

        Long userId;

        try {

            userId = Long.valueOf(
                    jwt.getToken().getSubject()
            );

        } catch (NumberFormatException exception) {

            throw ExecutionApiException.forbidden();
        }

        return userRepository.findById(userId)
                .filter(AppUser::isEnabled)
                .orElseThrow(
                        ExecutionApiException::forbidden
                );
    }

    private void requireWritePermission(AppUser actor) {

        if (actor.getRole() != UserRole.ADMIN
                && actor.getRole() != UserRole.OPERATOR) {

            throw ExecutionApiException.forbidden();
        }
    }

    private static Instant currentTime() {

        return Instant.now()
                .truncatedTo(ChronoUnit.MICROS);
    }

    private static Map<String, Object> snapshot(
            JobExecution execution
    ) {

        Map<String, Object> state = new LinkedHashMap<>();

        state.put("status", execution.getStatus().name());
        state.put("triggerType",
                execution.getTriggerType().name());
        state.put("jobType", execution.getJobType().name());
        state.put("priority", execution.getPriority().name());
        state.put("attemptCount", execution.getAttemptCount());
        state.put("version", execution.getVersion());

        state.put(
                "executionEngine",

                execution.getExecutionEngine() == null

                        ? null

                        : execution.getExecutionEngine().name()
        );

        state.put(
                "availableAt",

                execution.getAvailableAt() == null

                        ? null

                        : execution.getAvailableAt().toString()
        );

        state.put(
                "nextRetryAt",

                execution.getNextRetryAt() == null

                        ? null

                        : execution.getNextRetryAt().toString()
        );

        state.put(
                "cancellationRequestedAt",

                execution.getCancellationRequestedAt() == null

                        ? null

                        : execution.getCancellationRequestedAt()
                                   .toString()
        );

        state.put(
                "scheduledAt",
                execution.getScheduledAt().toString()
        );

        state.put(
                "completedAt",
                execution.getCompletedAt() == null
                        ? null
                        : execution.getCompletedAt().toString()
        );

        return state;
    }

    private void recordAudit(
            AppUser actor,
            JobExecution execution,
            String action,
            Map<String, Object> previous,
            Map<String, Object> current
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.USER);
        audit.setActorUserId(actor.getId());
        audit.setActorIdentifier("user:" + actor.getId());

        audit.setAction(action);
        audit.setResourceType("EXECUTION");

        audit.setResourceId(
                execution.getExecutionId().toString()
        );

        audit.setOutcome(AuditOutcome.SUCCESS);
        audit.setDescription("Execution management operation");

        audit.setPreviousState(previous);
        audit.setNewState(current);

        audit.setMetadata(
                Map.of("jobId", execution.getJobId())
        );

        auditRepository.save(audit);

        lifecycleEvents.appendExecution(
                EventType.valueOf(action),
                execution,
                currentTime()
        );
    }

    private static ExecutionResponse toResponse(
            JobExecution execution
    ) {

        return new ExecutionResponse(
                execution.getExecutionId(),
                execution.getJobId(),
                execution.getScheduleId(),
                execution.getTriggeredBy(),
                execution.getTriggerType(),
                execution.getStatus(),
                execution.getJobType(),
                execution.getPriority(),
                execution.getPayload(),
                execution.getTimeoutSeconds(),
                execution.getMaxRetries(),
                execution.getRetryDelaySeconds(),
                execution.getAttemptCount(),
                execution.getScheduledAt(),
                execution.getAvailableAt(),
                execution.getQueuedAt(),
                execution.getStartedAt(),
                execution.getCompletedAt(),
                execution.getNextRetryAt(),
                execution.getResultPayload(),
                execution.getErrorMessage(),
                execution.getCancellationRequestedAt(),
                execution.getCreatedAt(),
                execution.getUpdatedAt(),
                execution.getVersion(),
                execution.getRetryStrategy(),
                execution.getRetryMaxDelaySeconds(),
                execution.getRetryJitterPercent()
        );
    }
}
