package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.event.LifecycleEventService;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.audit.AuditWriteService;
import com.taskmesh.backend.repository.JobExecutionRepository;

import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityNotFoundException;
import jakarta.persistence.LockModeType;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;

import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static com.taskmesh.backend.execution.ExecutionDtos.*;

@Service
public class ExecutionService {

    private final JobExecutionRepository executionRepository;

    private final AppUserRepository userRepository;

    private final AuditWriteService auditWriter;

    private final LifecycleEventService lifecycleEvents;

    private final EntityManager entityManager;

    private final ExecutionLifecycleService localLifecycle;

    private final Optional<DistributedExecutionRetryService>
            distributedRetry;

    public ExecutionService(
            LifecycleEventService lifecycleEvents,
            JobExecutionRepository executionRepository,
            AppUserRepository userRepository,
            AuditWriteService auditWriter,
            EntityManager entityManager,
            ExecutionLifecycleService localLifecycle,
            Optional<DistributedExecutionRetryService>
                    distributedRetry
    ) {

        this.executionRepository = executionRepository;
        this.userRepository = userRepository;
        this.auditWriter = auditWriter;
        this.lifecycleEvents = lifecycleEvents;
        this.entityManager = entityManager;
        this.localLifecycle = Objects.requireNonNull(
                localLifecycle
        );
        this.distributedRetry = Objects.requireNonNull(
                distributedRetry
        );
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public ExecutionResponse trigger(Long jobId) {

        AppUser actor = requireCancellationActor();

        Job job = findJob(actor, jobId, true);

        entityManager.refresh(
                job,
                LockModeType.PESSIMISTIC_WRITE
        );

        if (actor.getRole() != UserRole.ADMIN

                && !actor.getId().equals(
                        job.getCreatedBy()
                )) {

            throw ExecutionApiException.jobNotFound();
        }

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

    /**
     * Resolve the internal row identity only after
     * applying the existing execution read policy.
     *
     * This is an internal service operation, not an
     * externally exposed endpoint.
     */
    @Transactional(readOnly = true)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR', 'VIEWER')")
    public long requireReadableExecutionRowId(
            UUID executionId
    ) {

        if (executionId == null
                || executionId.equals(new UUID(0L, 0L))) {

            throw ExecutionApiException.invalidQuery();
        }

        AppUser actor = currentActor();

        JobExecution execution = findExecution(executionId);

        requireExecutionAccess(actor, execution, false);

        return execution.getId();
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

    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public ExecutionResponse cancel(
            UUID executionId,
            CancelExecutionRequest request
    ) {

        AppUser actor = requireCancellationActor();

        validateCancellationRequest(
                executionId,
                request
        );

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

        return cancelLocked(actor, execution);
    }

    /**
     * Caller must hold the parent job and execution
     * write locks and validate the expected version.
     */
    private ExecutionResponse cancelLocked(
            AppUser actor,
            JobExecution execution
    ) {

        /*
         * Running cancellation is a durable request,
         * not an immediate terminal transition.
         *
         * Preserve the existing execution owner,
         * attempt, lease and fencing generation.
         *
         * Result application or lease recovery is
         * responsible for terminal cancellation.
         */
        if (execution.getStatus()
                == ExecutionStatus.RUNNING) {

            Map<String, Object> previous =
                    snapshot(execution);

            Instant requestedAt = currentTime();

            if (execution.getStartedAt() != null

                    && requestedAt.isBefore(
                            execution.getStartedAt()
                    )) {

                requestedAt =
                        execution.getStartedAt();
            }

            execution.transitionTo(
                    ExecutionStatus.CANCEL_REQUESTED
            );

            execution.setCancellationRequestedAt(
                    requestedAt
            );

            JobExecution saved =
                    executionRepository.saveAndFlush(
                            execution
                    );

            recordAudit(
                    actor,
                    saved,
                    "EXECUTION_CANCEL_REQUESTED",
                    previous,
                    snapshot(saved)
            );

            return toResponse(saved);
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

        /*
         * Immediate cancellation clears pending retries
         * and obsolete result payloads.
         *
         * Preserve the previous error message for
         * operational diagnostics and compatibility
         * with the existing cancellation contract.
         *
         * Historical attempts and ownership records
         * remain unchanged.
         */
        execution.setNextRetryAt(null);

        execution.setResultPayload(null);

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


    /**
     * Advances exactly one eligible retry transition.
     *
     * Automatic and manual retry share the same
     * engine-specific ownership and admission rules.
     */
    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public ExecutionResponse retry(
            UUID executionId,
            ManualRetryRequest request
    ) {

        AppUser actor = requireCancellationActor();

        ManualRetryPolicy.validateRequest(
                executionId,
                request
        );

        JobExecution execution =
                findExecution(executionId);

        Job job;

        try {

            job = findJob(
                    actor,
                    execution.getJobId(),
                    true
            );

        } catch (ExecutionApiException exception) {

            throw ExecutionApiException.notFound();
        }

        /*
         * Revalidate the parent under the canonical lock,
         * including potentially cached persistence state.
         */

        entityManager.refresh(
                job,
                LockModeType.PESSIMISTIC_WRITE
        );

        if (actor.getRole() != UserRole.ADMIN

                && !actor.getId().equals(
                        job.getCreatedBy()
                )) {

            throw ExecutionApiException.notFound();
        }

        entityManager.refresh(
                execution,
                LockModeType.PESSIMISTIC_WRITE
        );

        if (!Objects.equals(
                execution.getJobId(),
                job.getId()
        )) {

            throw ExecutionApiException.notFound();
        }

        if (!Objects.equals(
                execution.getVersion(),
                request.expectedVersion()
        )) {

            throw ExecutionApiException.staleVersion();
        }

        if (job.getStatus() != JobStatus.ACTIVE) {

            throw ExecutionApiException.invalidJobStatus();
        }

        Instant now = currentTime();

        var decision = ManualRetryPolicy.evaluate(
                execution,
                now
        );

        if (decision ==
                ManualRetryPolicy.Decision.INELIGIBLE) {

            throw ExecutionApiException.invalidTransition();
        }

        if (decision ==
                ManualRetryPolicy.Decision.RETRY_NOT_DUE) {

            throw ExecutionApiException.retryNotDue();
        }

        Map<String, Object> previous =
                snapshot(execution);

        int attemptCount =
                execution.getAttemptCount();

        int maxRetries =
                execution.getMaxRetries();

        long version =
                execution.getVersion();

        ExecutionEngine engine =
                execution.getExecutionEngine();

        ExecutionStatus expectedStatus =
                decision ==
                        ManualRetryPolicy.Decision.SCHEDULE_RETRY

                        ? ExecutionStatus.RETRY_SCHEDULED

                        : ExecutionStatus.QUEUED;

        boolean advanced;

        if (engine == ExecutionEngine.LOCAL) {

            advanced = decision ==
                    ManualRetryPolicy.Decision.SCHEDULE_RETRY

                    ? localLifecycle.scheduleRetry(
                            execution.getJobId(),
                            execution.getId(),
                            now,
                            version
                    )

                    : localLifecycle.requeueRetry(
                            execution.getJobId(),
                            execution.getId(),
                            now,
                            version
                    );

        } else if (engine == ExecutionEngine.DISTRIBUTED) {

            var coordinator =
                    distributedRetry.orElseThrow(
                            ExecutionApiException
                                    ::retryUnavailable
                    );

            var candidate =
                    coordinator.findManualRetryCandidate(
                            execution.getId(),
                            executionId,
                            version
                    ).orElseThrow(
                            ExecutionApiException
                                    ::retryUnavailable
                    );

            advanced = coordinator.advance(candidate);

        } else {

            throw ExecutionApiException.invalidTransition();
        }

        if (!advanced) {

            throw ExecutionApiException.retryUnavailable();
        }

        /*
         * Distributed advancement uses JDBC mutations.
         * Refresh the managed entity before validating
         * the committed transition and constructing the
         * API response.
         */

        entityManager.refresh(execution);

        if (execution.getStatus() != expectedStatus

                || execution.getVersion()
                    != Math.addExact(version, 1L)

                || execution.getAttemptCount()
                    != attemptCount

                || execution.getMaxRetries() != maxRetries

                || execution.getExecutionEngine() != engine) {

            throw new IllegalStateException(
                    "Manual retry transition invariant violated"
            );
        }

        recordManualRetryAudit(
                actor,
                execution,
                previous,
                decision,
                version
        );

        // Both the engine transition and initiating
        // user audit belong to this transaction.

        entityManager.flush();

        return toResponse(execution);
    }

    private void recordManualRetryAudit(
            AppUser actor,
            JobExecution execution,
            Map<String, Object> previous,
            ManualRetryPolicy.Decision decision,
            long expectedVersion
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.USER);

        audit.setActorUserId(actor.getId());

        audit.setActorIdentifier(
                "user:" + actor.getId()
        );

        audit.setAction("EXECUTION_MANUAL_RETRY");

        audit.setResourceType("EXECUTION");

        audit.setResourceId(
                execution.getExecutionId().toString()
        );

        audit.setOutcome(AuditOutcome.SUCCESS);

        audit.setDescription(
                "Authorized manual execution retry"
        );

        audit.setPreviousState(previous);

        audit.setNewState(snapshot(execution));

        audit.setMetadata(
                Map.of(
                        "jobId", execution.getJobId(),
                        "decision", decision.name(),
                        "expectedVersion", expectedVersion,
                        "executionEngine",
                            execution.getExecutionEngine().name(),
                        "remainingAttempts",
                            ExecutionRetryEligibilityPolicy
                                .remainingAttempts(
                                    execution.getAttemptCount(),
                                    execution.getMaxRetries()
                                )
                )
        );

        auditWriter.append(audit);

        /*
         * Do not append another lifecycle event here.
         * The selected retry coordinator has already
         * persisted the authoritative transition event.
         */
    }


    /**
     * Cancels an explicitly selected batch belonging
     * to a single parent job.
     *
     * Lock order:
     * account -> job -> executions in UUID order.
     *
     * Every item is validated before the first
     * cancellation mutation is applied.
     */
    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasRole('ADMIN')")
    public AdminCancellationResponse cancelBatch(
            Long jobId,
            AdminCancellationRequest request
    ) {

        AppUser actor = requireCancellationActor();

        // Do not rely solely on JWT authorities.
        if (actor.getRole() != UserRole.ADMIN) {

            throw ExecutionApiException.forbidden();
        }

        if (jobId == null

                || jobId <= 0

                || request == null

                || request.executions() == null

                || request.executions().isEmpty()

                || request.executions().size()
                    > MAX_ADMIN_BATCH_SIZE) {

            throw ExecutionApiException.invalidQuery();
        }

        // Canonical ordering and duplicate rejection.

        Map<UUID, Long> versions = new TreeMap<>();

        for (AdminCancellationItem item :
                request.executions()) {

            if (item == null) {

                throw ExecutionApiException.invalidQuery();
            }

            validateCancellationRequest(
                    item.executionId(),

                    new CancelExecutionRequest(
                            item.expectedVersion()
                    )
            );

            if (versions.putIfAbsent(
                    item.executionId(),
                    item.expectedVersion()
            ) != null) {

                throw ExecutionApiException.invalidQuery();
            }
        }

        Job job = findJob(actor, jobId, true);

        List<JobExecution> locked =
                new ArrayList<>(versions.size());

        for (var entry : versions.entrySet()) {

            JobExecution execution =
                    findExecution(entry.getKey());

            // Never acquire an execution write lock
            // belonging to an unrelated parent job.

            if (!Objects.equals(
                    execution.getJobId(),
                    job.getId()
            )) {

                throw ExecutionApiException.notFound();
            }

            entityManager.refresh(
                    execution,
                    LockModeType.PESSIMISTIC_WRITE
            );

            if (!Objects.equals(
                    execution.getJobId(),
                    job.getId()
            )) {

                throw ExecutionApiException.notFound();
            }

            if (!Objects.equals(
                    execution.getVersion(),
                    entry.getValue()
            )) {

                throw ExecutionApiException.staleVersion();
            }

            ExecutionStatus target =
                    execution.getStatus()
                        == ExecutionStatus.RUNNING

                    ? ExecutionStatus.CANCEL_REQUESTED

                    : ExecutionStatus.CANCELLED;

            if (!ExecutionStateMachine.canTransition(
                    execution.getStatus(),
                    target
            )) {

                throw ExecutionApiException.invalidTransition();
            }

            locked.add(execution);
        }

        // No cancellation mutation occurred above.
        // All batch members are now locked and valid.

        List<ExecutionResponse> results =
                new ArrayList<>(locked.size());

        for (JobExecution execution : locked) {

            results.add(
                    cancelLocked(actor, execution)
            );
        }

        // Surface persistence failures before
        // returning a successful response.

        entityManager.flush();

        return new AdminCancellationResponse(
                jobId,
                results
        );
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

    /**
     * Revalidate the current account while holding a
     * database read lock until the cancellation
     * transaction completes.
     *
     * Concurrent account updates must serialize
     * with this privileged execution operation.
     */
    private AppUser requireCancellationActor() {

        AppUser actor = currentActor();

        try {

            entityManager.refresh(
                    actor,
                    LockModeType.PESSIMISTIC_READ
            );

        } catch (EntityNotFoundException exception) {

            throw ExecutionApiException.forbidden();
        }

        if (!actor.isEnabled()) {

            throw ExecutionApiException.forbidden();
        }

        requireWritePermission(actor);

        return actor;
    }

    /**
     * Validate direct service calls as well as
     * requests passing through controller validation.
     */
    private static void validateCancellationRequest(
            UUID executionId,
            CancelExecutionRequest request
    ) {

        if (executionId == null

                || executionId.equals(
                        new UUID(0L, 0L)
                )

                || request == null

                || request.expectedVersion() == null

                || request.expectedVersion() < 0) {

            throw ExecutionApiException.invalidQuery();
        }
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

        auditWriter.append(audit);

        Instant occurredAt =
                "EXECUTION_CANCEL_REQUESTED".equals(action)

                        ? execution.getCancellationRequestedAt()

                        : currentTime();

        lifecycleEvents.appendExecution(
                EventType.valueOf(action),
                execution,
                occurredAt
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
