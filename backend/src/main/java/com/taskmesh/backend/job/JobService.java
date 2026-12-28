package com.taskmesh.backend.job;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.event.LifecycleEventService;
import com.taskmesh.common.domain.EventType;
import java.time.Instant;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.execution.ExecutionRetryConfiguration;
import com.taskmesh.backend.entity.AuditLog;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;
import com.taskmesh.backend.audit.AuditWriteService;

import com.taskmesh.common.domain.UserRole;
import com.taskmesh.common.domain.JobStatus;
import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityNotFoundException;
import jakarta.persistence.LockModeType;
import jakarta.persistence.PersistenceContext;

import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import static com.taskmesh.backend.job.JobDtos.*;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;

import java.util.Set;

@Service
public class JobService {

    private static final int MAX_PAYLOAD_BYTES = 65536;

    private final JobRepository jobRepository;

    private final AppUserRepository userRepository;

    private final AuditWriteService auditWriter;

    private final JdbcTemplate jdbcTemplate;

    private final JsonMapper jsonMapper;

    private final LifecycleEventService lifecycleEvents;

    @PersistenceContext
    private EntityManager entityManager;

    public JobService(
            JobRepository jobRepository,
            AppUserRepository userRepository,
            AuditWriteService auditWriter,
            JdbcTemplate jdbcTemplate,
            JsonMapper jsonMapper,
            LifecycleEventService lifecycleEvents
    ) {

        this.jobRepository = jobRepository;
        this.userRepository = userRepository;
        this.auditWriter = auditWriter;
        this.jdbcTemplate = jdbcTemplate;
        this.jsonMapper = jsonMapper;
        this.lifecycleEvents = lifecycleEvents;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public JobResponse create(
            JobConfigRequest request
    ) {

        AppUser actor = requireLockedWriteActor();

        validateConfiguration(request);

        Job job = new Job();

        job.setCreatedBy(actor.getId());
        job.setStatus(JobStatus.DRAFT);

        applyConfiguration(job, request);

        Job saved = jobRepository.saveAndFlush(job);

        recordAudit(
                actor,
                saved,
                "JOB_CREATED",
                null,
                snapshot(saved)
        );

        return toResponse(saved);
    }

    @Transactional(readOnly = true)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR', 'VIEWER')")
    public JobResponse getById(Long jobId) {

        AppUser actor = currentActor();

        return toResponse(
                findAccessibleJob(actor, jobId)
        );
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public JobResponse update(
            Long jobId,
            UpdateJobRequest request
    ) {

        AppUser actor = requireLockedWriteActor();

        Job job = findLockedAccessibleJob(actor, jobId);

        if (!Objects.equals(
                job.getVersion(),
                request.expectedVersion()
        )) {

            throw JobApiException.staleVersion();
        }

        if (job.getStatus() != JobStatus.DRAFT
                && job.getStatus() != JobStatus.PAUSED) {

            throw JobApiException.invalidTransition();
        }

        validateConfiguration(
                request.configuration()
        );

        Map<String, Object> previousState =
                snapshot(job);

        applyConfiguration(
                job,
                request.configuration()
        );

        Job updated =
                jobRepository.saveAndFlush(job);

        if (!previousState.equals(snapshot(updated))) {

            recordAudit(
                    actor,
                    updated,
                    "JOB_UPDATED",
                    previousState,
                    snapshot(updated)
            );
        }

        return toResponse(updated);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public JobResponse transition(
            Long jobId,
            JobLifecycleAction action,
            JobLifecycleRequest request
    ) {

        AppUser actor = requireLockedWriteActor();

        Job job = findLockedAccessibleJob(actor, jobId);

        if (!Objects.equals(
                job.getVersion(),
                request.expectedVersion()
        )) {

            throw JobApiException.staleVersion();
        }

        action.validate(job.getStatus());

        Map<String, Object> previousState =
                snapshot(job);

        job.setStatus(action.getTargetStatus());

        Job updated =
                jobRepository.saveAndFlush(job);

        recordAudit(
                actor,
                updated,
                action.getAuditAction(),
                previousState,
                snapshot(updated)
        );

        return toResponse(updated);
    }

    @Transactional(readOnly = true)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR', 'VIEWER')")
    public JobPageResponse listJobs(JobQuery query) {

        AppUser actor = currentActor();

        validateQuery(query);

        Long ownerId;

        if (actor.getRole() == UserRole.ADMIN) {

            ownerId = query.createdBy();

        } else {

            if (query.createdBy() != null) {
                throw JobApiException.forbidden();
            }

            ownerId = actor.getId();
        }

        Sort.Direction direction;

        try {

            direction = Sort.Direction.fromString(
                    query.direction()
            );

        } catch (IllegalArgumentException exception) {

            throw JobApiException.invalidQuery();
        }

        Sort sort = Sort.by(
                direction,
                query.sortBy()
        );

        // Use the unique primary key as a deterministic
        // secondary sorting field.
        if (!"id".equals(query.sortBy())) {

            sort = sort.and(
                    Sort.by(direction, "id")
            );
        }

        PageRequest pageable = PageRequest.of(
                query.page(),
                query.size(),
                sort
        );

        Page<Job> jobs = jobRepository.findAll(
                JobSpecifications.matching(
                        ownerId,
                        query.search(),
                        query.status(),
                        query.jobType(),
                        query.priority()
                ),
                pageable
        );

        return new JobPageResponse(
                jobs.getContent()
                        .stream()
                        .map(JobService::toResponse)
                        .toList(),
                jobs.getNumber(),
                jobs.getSize(),
                jobs.getTotalElements(),
                jobs.getTotalPages(),
                jobs.isFirst(),
                jobs.isLast()
        );
    }

    private static void validateQuery(JobQuery query) {

        Set<String> allowedSortFields = Set.of(
                "id",
                "name",
                "status",
                "jobType",
                "createdAt",
                "updatedAt"
        );

        if (query.page() < 0
                || query.page() > 100000
                || query.size() < 1
                || query.size() > 100
                || query.sortBy() == null
                || !allowedSortFields.contains(query.sortBy())
                || query.direction() == null) {

            throw JobApiException.invalidQuery();
        }

        if (query.createdBy() != null
                && query.createdBy() <= 0) {

            throw JobApiException.invalidQuery();
        }

        if (query.search() != null
                && (query.search().length() > 150
                || query.search().indexOf('\0') >= 0)) {

            throw JobApiException.invalidQuery();
        }
    }

    private AppUser currentActor() {

        var authentication =
                SecurityContextHolder
                        .getContext()
                        .getAuthentication();

        if (!(authentication
                instanceof JwtAuthenticationToken jwt)
                || !jwt.isAuthenticated()) {

            throw JobApiException.forbidden();
        }

        Long userId;

        try {

            userId = Long.valueOf(
                    jwt.getToken().getSubject()
            );

        } catch (NumberFormatException exception) {

            throw JobApiException.forbidden();
        }

        return userRepository
                .findById(userId)
                .filter(AppUser::isEnabled)
                .orElseThrow(
                        JobApiException::forbidden
                );
    }

    /**
     * Retain the current account read lock until the
     * job mutation transaction completes.
     */
    private AppUser requireLockedWriteActor() {

        AppUser actor = currentActor();

        try {

            entityManager.refresh(
                    actor,
                    LockModeType.PESSIMISTIC_READ
            );

        } catch (EntityNotFoundException exception) {

            throw JobApiException.forbidden();
        }

        if (!actor.isEnabled()) {

            throw JobApiException.forbidden();
        }

        requireWritePermission(actor);

        return actor;
    }

    /**
     * Canonical mutation lock order:
     * authenticated account -> parent job.
     */
    private Job findLockedAccessibleJob(
            AppUser actor,
            Long jobId
    ) {

        Job job = findAccessibleJob(actor, jobId);

        try {

            entityManager.refresh(
                    job,
                    LockModeType.PESSIMISTIC_WRITE
            );

        } catch (EntityNotFoundException exception) {

            throw JobApiException.notFound();
        }

        if (actor.getRole() != UserRole.ADMIN

                && !actor.getId().equals(
                        job.getCreatedBy()
                )) {

            throw JobApiException.notFound();
        }

        return job;
    }

    private void requireWritePermission(
            AppUser actor
    ) {

        if (actor.getRole() != UserRole.ADMIN
                && actor.getRole() != UserRole.OPERATOR) {

            throw JobApiException.forbidden();
        }
    }

    private Job findAccessibleJob(
            AppUser actor,
            Long jobId
    ) {

        if (actor.getRole() == UserRole.ADMIN) {

            return jobRepository
                    .findById(jobId)
                    .orElseThrow(
                            JobApiException::notFound
                    );
        }

        return jobRepository
                .findByIdAndCreatedBy(
                        jobId,
                        actor.getId()
                )
                .orElseThrow(
                        JobApiException::notFound
                );
    }

    private void validateConfiguration(
            JobConfigRequest request
    ) {

        if (request.name().isBlank()
                || request.name().indexOf('\0') >= 0
                || (request.description() != null
                    && request.description().indexOf('\0') >= 0)) {

            throw JobApiException.invalidConfiguration();
        }

        String serialized;

        try {

            serialized = jsonMapper.writeValueAsString(
                    request.payload()
            );

        } catch (RuntimeException exception) {

            throw JobApiException.invalidConfiguration();
        }

        if (serialized.getBytes(
                StandardCharsets.UTF_8
        ).length > MAX_PAYLOAD_BYTES) {

            throw JobApiException.payloadTooLarge();
        }

        Boolean validSize;

        try {

            validSize = jdbcTemplate.queryForObject(
                    """
                    SELECT
                        octet_length(value::text) <= 65536
                        AND pg_column_size(value) <= 65536
                    FROM (
                        SELECT CAST(? AS jsonb) AS value
                    ) AS payload
                    """,
                    Boolean.class,
                    serialized
            );

        } catch (DataAccessException exception) {

            Throwable cause = exception;

            while (cause != null) {

                if (cause instanceof java.sql.SQLException sql
                        && sql.getSQLState() != null
                        && sql.getSQLState().startsWith("22")) {

                    throw JobApiException.invalidConfiguration();
                }

                cause = cause.getCause();
            }

            throw exception;
        }

        if (!Boolean.TRUE.equals(validSize)) {

            throw JobApiException.payloadTooLarge();
        }
    }

    static ExecutionRetryConfiguration resolveRetryConfiguration(
            Job job,
            JobConfigRequest request
    ) {

        try {

            return new ExecutionRetryConfiguration(

                    request.retryStrategy() == null
                            ? job.getRetryStrategy()
                            : request.retryStrategy(),

                    request.maxRetries(),

                    request.retryDelaySeconds(),

                    request.retryMaxDelaySeconds() == null
                            ? job.getRetryMaxDelaySeconds()
                            : request.retryMaxDelaySeconds(),

                    request.retryJitterPercent() == null
                            ? job.getRetryJitterPercent()
                            : request.retryJitterPercent()
            );

        } catch (IllegalArgumentException | NullPointerException exception) {

            throw JobApiException.invalidConfiguration();
        }
    }

    private static void applyConfiguration(
            Job job,
            JobConfigRequest request
    ) {

        ExecutionRetryConfiguration retry =
                resolveRetryConfiguration(job, request);

        job.setName(
                request.name().trim()
        );

        job.setDescription(
                request.description() == null
                        ? null
                        : request.description().trim()
        );

        job.setJobType(request.jobType());
        job.setPriority(request.priority());

        job.setPayload(
                new LinkedHashMap<>(request.payload())
        );

        job.setTimeoutSeconds(
                request.timeoutSeconds()
        );

        job.setMaxRetries(
                request.maxRetries()
        );

        job.setRetryDelaySeconds(
                retry.initialDelaySeconds()
        );

        job.setRetryStrategy(
                retry.strategy()
        );

        job.setRetryMaxDelaySeconds(
                retry.maxDelaySeconds()
        );

        job.setRetryJitterPercent(
                retry.jitterPercent()
        );
    }

    private static Map<String, Object> snapshot(
            Job job
    ) {

        Map<String, Object> state =
                new LinkedHashMap<>();

        state.put("status", job.getStatus().name());
        state.put("jobType", job.getJobType().name());
        state.put("priority", job.getPriority().name());
        state.put("timeoutSeconds", job.getTimeoutSeconds());
        state.put("maxRetries", job.getMaxRetries());
        state.put("retryDelaySeconds", job.getRetryDelaySeconds());
        state.put("retryStrategy", job.getRetryStrategy().name());
        state.put("retryMaxDelaySeconds", job.getRetryMaxDelaySeconds());
        state.put("retryJitterPercent", job.getRetryJitterPercent());
        state.put("version", job.getVersion());

        return state;
    }

    private void recordAudit(
            AppUser actor,
            Job job,
            String action,
            Map<String, Object> previousState,
            Map<String, Object> newState
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.USER);
        audit.setActorUserId(actor.getId());

        audit.setActorIdentifier(
                "user:" + actor.getId()
        );

        audit.setAction(action);
        audit.setResourceType("JOB");

        audit.setResourceId(
                job.getId().toString()
        );

        audit.setOutcome(AuditOutcome.SUCCESS);

        audit.setDescription(
                "Job configuration operation completed"
        );

        audit.setPreviousState(previousState);
        audit.setNewState(newState);
        audit.setMetadata(Map.of());

        auditWriter.append(audit);

        lifecycleEvents.appendJob(
                resolveEventType(action),
                job,
                Instant.now()
        );
    }

    private static EventType resolveEventType(
            String action
    ) {
        return switch (action) {
            case "JOB_CREATED" -> EventType.JOB_CREATED;
            case "JOB_UPDATED" -> EventType.JOB_UPDATED;
            case "JOB_ACTIVATED",
                 "JOB_RESUMED" -> EventType.JOB_ACTIVATED;
            case "JOB_PAUSED" -> EventType.JOB_PAUSED;
            case "JOB_ARCHIVED" -> EventType.JOB_ARCHIVED;

            default -> throw new IllegalArgumentException(
                    "Unsupported job lifecycle action: " + action
            );
        };
    }

    private static JobResponse toResponse(
            Job job
    ) {

        return new JobResponse(
                job.getId(),
                job.getCreatedBy(),
                job.getName(),
                job.getDescription(),
                job.getJobType(),
                job.getStatus(),
                job.getPriority(),
                job.getPayload(),
                job.getTimeoutSeconds(),
                job.getMaxRetries(),
                job.getRetryDelaySeconds(),
                job.getCreatedAt(),
                job.getUpdatedAt(),
                job.getVersion(),
                job.getRetryStrategy(),
                job.getRetryMaxDelaySeconds(),
                job.getRetryJitterPercent()
        );
    }
}
