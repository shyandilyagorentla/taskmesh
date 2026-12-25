package com.taskmesh.backend.deadletter;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;
import com.taskmesh.backend.repository.JobExecutionRepository;

import com.taskmesh.common.domain.*;

import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static com.taskmesh.backend.deadletter.DeadLetterDtos.*;

@Service
public class DeadLetterManagementService {

    private final DeadLetterRepository deadLetters;

    private final JobExecutionRepository executions;

    private final JobRepository jobs;

    private final AppUserRepository users;


    public DeadLetterManagementService(

            DeadLetterRepository deadLetters,

            JobExecutionRepository executions,

            JobRepository jobs,

            AppUserRepository users

    ) {

        this.deadLetters =
                Objects.requireNonNull(deadLetters);

        this.executions =
                Objects.requireNonNull(executions);

        this.jobs =
                Objects.requireNonNull(jobs);

        this.users =
                Objects.requireNonNull(users);
    }


    @Transactional(
            readOnly = true,
            isolation = Isolation.REPEATABLE_READ
    )
    @PreAuthorize(
            "hasAnyRole('ADMIN', 'OPERATOR', 'VIEWER')"
    )
    public DeadLetterResponse getByExecutionId(
            UUID executionId
    ) {

        AppUser actor = currentActor();

        requireUuid(executionId);

        DeadLetterEntry entry =
                deadLetters.findByExecutionId(
                        executionId
                ).orElseThrow(
                        DeadLetterException::notFound
                );

        requireJobAccess(
                actor,
                entry.jobId()
        );

        var records = loadExecutions(
                java.util.List.of(entry)
        );

        return toResponse(
                entry,
                records
        );
    }


    @Transactional(
            readOnly = true,
            isolation = Isolation.REPEATABLE_READ
    )
    @PreAuthorize(
            "hasAnyRole('ADMIN', 'OPERATOR', 'VIEWER')"
    )
    public DeadLetterPageResponse list(

            DeadLetterStatus status,

            Long jobId,

            Long ownerId,

            UUID afterExecutionId,

            int limit

    ) {

        AppUser actor = currentActor();

        if (limit < 1 || limit > 100) {

            throw DeadLetterException.invalidQuery();
        }

        if (jobId != null && jobId <= 0) {

            throw DeadLetterException.invalidQuery();
        }

        if (ownerId != null && ownerId <= 0) {

            throw DeadLetterException.invalidQuery();
        }

        boolean administrator =
                actor.getRole() == UserRole.ADMIN;

        // Only administrators may explicitly select
        // another owner's records.

        if (!administrator && ownerId != null) {

            throw DeadLetterException.forbidden();
        }

        Long effectiveOwnerId = administrator

                ? ownerId

                : actor.getId();

        if (jobId != null) {

            requireJobAccess(
                    actor,
                    jobId
            );
        }

        DeadLetterRepository.Cursor cursor = null;

        if (afterExecutionId != null) {

            requireUuid(afterExecutionId);

            DeadLetterEntry previous =
                    deadLetters.findByExecutionId(
                            afterExecutionId
                    ).orElseThrow(
                            DeadLetterException::notFound
                    );

            Job cursorJob = requireJobAccess(
                    actor,
                    previous.jobId()
            );

            if (jobId != null
                    && !jobId.equals(previous.jobId())) {

                throw DeadLetterException.invalidQuery();
            }

            if (effectiveOwnerId != null

                    && !effectiveOwnerId.equals(
                            cursorJob.getCreatedBy()
                    )) {

                throw DeadLetterException.notFound();
            }

            cursor = new DeadLetterRepository.Cursor(

                    previous.deadLetteredAt(),

                    previous.executionRowId()
            );
        }

        var page = deadLetters.findPage(

                status,

                jobId,

                effectiveOwnerId,

                cursor,

                limit
        );

        var records =
                loadExecutions(
                        page.entries()
                );

        var responses =
                new ArrayList<DeadLetterResponse>();

        for (DeadLetterEntry entry : page.entries()) {

            responses.add(
                    toResponse(
                            entry,
                            records
                    )
            );
        }

        UUID nextCursor = null;

        if (page.hasMore()) {

            // Public cursor uses an execution UUID,
            // never an internal database identifier.

            nextCursor =
                    responses.getLast().executionId();
        }

        return new DeadLetterPageResponse(

                responses,

                nextCursor,

                page.hasMore()
        );
    }


    private Map<Long, JobExecution> loadExecutions(
            java.util.List<DeadLetterEntry> entries
    ) {

        var ids = new LinkedHashSet<Long>();

        for (DeadLetterEntry entry : entries) {

            ids.add(
                    entry.executionRowId()
            );

            if (entry.replayExecutionRowId() != null) {

                ids.add(
                        entry.replayExecutionRowId()
                );
            }
        }

        Map<Long, JobExecution> records =
                new HashMap<>();

        if (ids.isEmpty()) {

            return records;
        }

        for (JobExecution execution :
                executions.findAllById(ids)) {

            records.put(
                    execution.getId(),
                    execution
            );
        }

        if (records.size() != ids.size()) {

            throw new IllegalStateException(
                    "Incomplete dead-letter execution lineage"
            );
        }

        return records;
    }


    private DeadLetterResponse toResponse(

            DeadLetterEntry entry,

            Map<Long, JobExecution> records

    ) {

        JobExecution original =
                records.get(
                        entry.executionRowId()
                );

        if (original == null

                || original.getStatus()
                    != ExecutionStatus.DEAD_LETTER

                || !Objects.equals(
                        original.getJobId(),
                        entry.jobId()
                )

                || !Objects.equals(
                        original.getCompletedAt(),
                        entry.deadLetteredAt()
                )) {

            throw new IllegalStateException(
                    "Inconsistent dead-letter registry"
            );
        }

        UUID replayExecutionId = null;

        if (entry.replayExecutionRowId() != null) {

            JobExecution replacement =
                    records.get(
                            entry.replayExecutionRowId()
                    );

            if (replacement == null

                    || !Objects.equals(
                            original.getJobId(),
                            replacement.getJobId()
                    )) {

                throw new IllegalStateException(
                        "Invalid dead-letter replay lineage"
                );
            }

            replayExecutionId =
                    replacement.getExecutionId();
        }

        String failureCode =
                classifyFailure(
                        original.getErrorMessage()
                );

        return new DeadLetterResponse(

                original.getExecutionId(),

                entry.jobId(),

                original.getJobType(),

                original.getPriority(),

                original.getExecutionEngine(),

                original.getStatus(),

                entry.status(),

                failureCode,

                describeFailure(failureCode),

                original.getAttemptCount(),

                original.getMaxRetries(),

                original.getMaxRetries() + 1,

                original.getRetryStrategy(),

                original.getRetryDelaySeconds(),

                original.getRetryMaxDelaySeconds(),

                original.getRetryJitterPercent(),

                entry.deadLetteredAt(),

                replayExecutionId,

                entry.replayRequestedBy(),

                entry.replayRequestId(),

                entry.replayedAt(),

                original.getVersion(),

                entry.version()
        );
    }


    private static String classifyFailure(
            String errorMessage
    ) {

        if (errorMessage == null) {

            return "UNKNOWN";
        }

        int separator =
                errorMessage.indexOf(':');

        if (separator <= 0) {

            return "UNKNOWN";
        }

        String code = errorMessage.substring(
                0,
                separator
        );

        return switch (code) {

            case "INVALID_PAYLOAD",

                 "HANDLER_NOT_FOUND",

                 "PERMANENT_FAILURE",

                 "TRANSIENT_FAILURE",

                 "TIMED_OUT",

                 "LEASE_EXPIRED" -> code;

            default -> "UNKNOWN";
        };
    }


    private static String describeFailure(
            String failureCode
    ) {

        return switch (failureCode) {

            case "INVALID_PAYLOAD" ->
                    "Execution payload validation failed";

            case "HANDLER_NOT_FOUND" ->
                    "Required execution handler unavailable";

            case "PERMANENT_FAILURE" ->
                    "Non-retryable execution failure";

            case "TRANSIENT_FAILURE" ->
                    "Transient failure reached terminal state";

            case "TIMED_OUT" ->
                    "Execution timeout reached terminal state";

            case "LEASE_EXPIRED" ->
                    "Distributed execution ownership expired";

            default ->
                    "Unclassified terminal execution failure";
        };
    }


    private Job requireJobAccess(
            AppUser actor,
            long jobId
    ) {

        Job job = jobs.findById(jobId)
                .orElseThrow(
                        DeadLetterException::notFound
                );

        if (actor.getRole() != UserRole.ADMIN

                && !actor.getId().equals(
                        job.getCreatedBy()
                )) {

            // Do not disclose whether another
            // user's execution exists.

            throw DeadLetterException.notFound();
        }

        return job;
    }


    private AppUser currentActor() {

        var authentication =
                SecurityContextHolder
                        .getContext()
                        .getAuthentication();

        if (!(authentication
                instanceof JwtAuthenticationToken jwt)

                || !jwt.isAuthenticated()) {

            throw DeadLetterException.forbidden();
        }

        Long userId;

        try {

            userId = Long.valueOf(
                    jwt.getToken().getSubject()
            );

        } catch (NumberFormatException exception) {

            throw DeadLetterException.forbidden();
        }

        return users.findById(userId)

                .filter(AppUser::isEnabled)

                .filter(user ->

                        user.getRole() == UserRole.ADMIN

                        || user.getRole() == UserRole.OPERATOR

                        || user.getRole() == UserRole.VIEWER
                )

                .orElseThrow(
                        DeadLetterException::forbidden
                );
    }


    private static void requireUuid(UUID value) {

        if (value == null

                || value.equals(
                        new UUID(0L, 0L)
                )) {

            throw DeadLetterException.invalidQuery();
        }
    }
}
