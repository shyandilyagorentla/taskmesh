package com.taskmesh.backend.deadletter;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.audit.AuditWriteService;
import com.taskmesh.backend.repository.JobExecutionRepository;

import com.taskmesh.backend.event.LifecycleEventService;

import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityNotFoundException;
import jakarta.persistence.LockModeType;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static com.taskmesh.backend.deadletter.DeadLetterDtos.*;
import static com.taskmesh.backend.deadletter.DeadLetterException.Code.*;

@Service
public class DeadLetterReplayService {

    private final DeadLetterRepository deadLetters;

    private final JobExecutionRepository executions;

    private final AppUserRepository users;

    private final AuditWriteService auditWriter;

    private final LifecycleEventService lifecycleEvents;

    private final EntityManager entityManager;

    private final JdbcTemplate jdbc;


    public DeadLetterReplayService(

            DeadLetterRepository deadLetters,

            JobExecutionRepository executions,

            AppUserRepository users,

            AuditWriteService auditWriter,

            LifecycleEventService lifecycleEvents,

            EntityManager entityManager,

            JdbcTemplate jdbc

    ) {

        this.deadLetters = deadLetters;

        this.executions = executions;

        this.users = users;

        this.auditWriter = auditWriter;

        this.lifecycleEvents = lifecycleEvents;

        this.entityManager = entityManager;

        this.jdbc = jdbc;
    }


    @Transactional(
            isolation = Isolation.READ_COMMITTED
    )
    @PreAuthorize(
            "hasAnyRole('ADMIN', 'OPERATOR')"
    )
    public ReplayResponse replay(

            UUID originalExecutionId,

            ReplayRequest request

    ) {

        AppUser actor = currentActor();

        validateRequest(
                originalExecutionId,
                request
        );

        /*
         * Serialize identical replay request identities
         * before acquiring job or execution row locks.
         *
         * This also protects requests targeting
         * different parent jobs.
         */
        lockReplayRequest(
                request.requestId()
        );

        /*
         * Initial discovery does not acquire a lock.
         * All mutable state is revalidated after
         * acquiring the canonical lock hierarchy.
         */
        DeadLetterEntry discovered =
                deadLetters.findByExecutionId(
                        originalExecutionId
                ).orElseThrow(
                        DeadLetterException::notFound
                );

        Job job = entityManager.find(

                Job.class,

                discovered.jobId(),

                LockModeType.PESSIMISTIC_WRITE
        );

        if (job == null

                || (
                    actor.getRole() != UserRole.ADMIN

                    && !actor.getId().equals(
                            job.getCreatedBy()
                    )
                )) {

            throw DeadLetterException.notFound();
        }


        JobExecution original =
                entityManager.find(

                        JobExecution.class,

                        discovered.executionRowId(),

                        LockModeType.PESSIMISTIC_WRITE
                );

        if (original == null

                || !Objects.equals(
                        original.getExecutionId(),
                        originalExecutionId
                )

                || !Objects.equals(
                        original.getJobId(),
                        job.getId()
                )) {

            throw DeadLetterException.notFound();
        }


        DeadLetterEntry locked =
                deadLetters.lockByExecutionRowId(
                        original.getId()
                ).orElseThrow(
                        DeadLetterException::notFound
                );

        validateOriginal(
                original,
                locked
        );


        /*
         * Return an existing replay for the same
         * original execution, actor and request UUID.
         *
         * Duplicate delivery does not consume another
         * execution or require the latest version.
         */
        var previousRequest =
                deadLetters.findByReplayRequestId(
                        request.requestId()
                );

        if (previousRequest.isPresent()) {

            DeadLetterEntry previous =
                    previousRequest.orElseThrow();

            if (previous.executionRowId()
                        != locked.executionRowId()

                    || !Objects.equals(
                            previous.replayRequestedBy(),
                            actor.getId()
                    )) {

                throw new DeadLetterException(

                        DEAD_LETTER_REQUEST_CONFLICT,

                        "Replay request identifier is already in use"
                );
            }

            return existingReplay(
                    original,
                    previous
            );
        }


        if (locked.isReplayed()) {

            throw new DeadLetterException(

                    DEAD_LETTER_ALREADY_REPLAYED,

                    "Dead-letter entry has already been replayed"
            );
        }


        if (locked.version()
                != request.expectedVersion()) {

            throw new DeadLetterException(

                    DEAD_LETTER_VERSION_CONFLICT,

                    "Dead-letter entry version has changed"
            );
        }


        if (job.getStatus() != JobStatus.ACTIVE) {

            throw new DeadLetterException(

                    DEAD_LETTER_JOB_NOT_ACTIVE,

                    "Parent job must be active before replay"
            );
        }


        /*
         * Sample the database clock after the
         * execution and registry locks are acquired.
         */
        Instant replayedAt = Objects.requireNonNull(

                jdbc.queryForObject(

                        "SELECT clock_timestamp()",

                        OffsetDateTime.class
                )

        ).toInstant();

        if (replayedAt.isBefore(
                locked.deadLetteredAt()
        )) {

            throw new IllegalStateException(
                    "Database clock precedes terminal execution timestamp"
            );
        }


        JobExecution replacement =
                createReplacement(

                        original,

                        actor,

                        replayedAt
                );

        replacement =
                executions.saveAndFlush(
                        replacement
                );


        boolean updated = deadLetters.markReplayed(

                original.getId(),

                replacement.getId(),

                actor.getId(),

                request.requestId(),

                replayedAt,

                locked.version()
        );

        if (!updated) {

            /*
             * The replacement must not survive a
             * failed registry update.
             */
            throw new DeadLetterException(

                    DEAD_LETTER_VERSION_CONFLICT,

                    "Dead-letter replay transition rejected"
            );
        }


        recordReplayAudit(

                actor,

                original,

                replacement,

                locked,

                request.requestId(),

                replayedAt
        );


        recordCreation(

                actor,

                original,

                replacement,

                request.requestId(),

                replayedAt
        );

        lifecycleEvents.appendDeadLetterReplay(

                original,

                replacement,

                actor.getId(),

                request.requestId(),

                locked.version() + 1,

                replayedAt
        );


        return new ReplayResponse(

                original.getExecutionId(),

                replacement.getExecutionId(),

                original.getJobId(),

                request.requestId(),

                replayedAt,

                locked.version() + 1,

                false
        );
    }




    /**
     * The transaction-scoped advisory lock protects
     * the global replay request identity.
     *
     * Lock order:
     *
     * authenticated account -> request identity
     * -> parent job -> execution -> dead-letter registry
     *
     * PostgreSQL releases this lock automatically
     * at commit or rollback.
     */
    private void lockReplayRequest(UUID requestId) {

        String isolation = jdbc.queryForObject(
                "SHOW transaction_isolation",
                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Dead-letter replay requires READ_COMMITTED"
            );
        }

        Integer acquired = jdbc.queryForObject(

                """
                SELECT 1

                FROM pg_advisory_xact_lock(
                    hashtextextended(
                        CAST(? AS text),
                        0
                    )
                )
                """,

                Integer.class,

                "taskmesh.deadletter.replay:"
                        + requestId
        );

        if (!Integer.valueOf(1).equals(acquired)) {

            throw new IllegalStateException(
                    "Replay request lock acquisition failed"
            );
        }
    }

    private JobExecution createReplacement(

            JobExecution original,

            AppUser actor,

            Instant replayedAt

    ) {

        JobExecution replacement =
                new JobExecution();

        replacement.setJobId(
                original.getJobId()
        );

        replacement.setTriggeredBy(
                actor.getId()
        );

        replacement.setScheduleId(null);

        replacement.setTriggerType(
                TriggerType.MANUAL
        );

        replacement.setJobType(
                original.getJobType()
        );

        replacement.setPriority(
                original.getPriority()
        );

        replacement.setPayload(
                new LinkedHashMap<>(
                        original.getPayload()
                )
        );

        replacement.setTimeoutSeconds(
                original.getTimeoutSeconds()
        );

        replacement.setMaxRetries(
                original.getMaxRetries()
        );

        replacement.setRetryDelaySeconds(
                original.getRetryDelaySeconds()
        );

        replacement.setRetryStrategy(
                original.getRetryStrategy()
        );

        replacement.setRetryMaxDelaySeconds(
                original.getRetryMaxDelaySeconds()
        );

        replacement.setRetryJitterPercent(
                original.getRetryJitterPercent()
        );

        replacement.setAttemptCount(0);

        replacement.setScheduledAt(replayedAt);

        replacement.setAvailableAt(replayedAt);

        /*
         * Do not copy:
         *
         * execution identity
         * execution ownership
         * previous result or error
         * completion timestamps
         * cancellation state
         * existing attempts or leases
         */

        return replacement;
    }


    private ReplayResponse existingReplay(

            JobExecution original,

            DeadLetterEntry entry

    ) {

        if (!entry.isReplayed()

                || entry.replayExecutionRowId()
                    == null) {

            throw new IllegalStateException(
                    "Incomplete replay registry state"
            );
        }

        JobExecution replacement =
                executions.findById(
                        entry.replayExecutionRowId()
                ).orElseThrow(
                        () -> new IllegalStateException(
                                "Missing replay execution"
                        )
                );

        if (!Objects.equals(

                original.getJobId(),

                replacement.getJobId()

        )) {

            throw new IllegalStateException(
                    "Invalid replay execution lineage"
            );
        }

        return new ReplayResponse(

                original.getExecutionId(),

                replacement.getExecutionId(),

                original.getJobId(),

                entry.replayRequestId(),

                entry.replayedAt(),

                entry.version(),

                true
        );
    }



    private void recordReplayAudit(

            AppUser actor,

            JobExecution original,

            JobExecution replacement,

            DeadLetterEntry previous,

            UUID requestId,

            Instant replayedAt

    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(
                AuditActorType.USER
        );

        audit.setActorUserId(
                actor.getId()
        );

        audit.setActorIdentifier(
                "user:" + actor.getId()
        );

        audit.setAction(
                "DEAD_LETTER_REPLAYED"
        );

        audit.setResourceType(
                "EXECUTION"
        );

        audit.setResourceId(
                original.getExecutionId().toString()
        );

        audit.setOutcome(
                AuditOutcome.SUCCESS
        );

        audit.setDescription(
                "Dead-letter execution manually replayed"
        );

        audit.setPreviousState(

                Map.of(
                        "status",
                        previous.status().name(),

                        "version",
                        previous.version()
                )
        );

        audit.setNewState(

                Map.of(
                        "status",
                        DeadLetterStatus.REPLAYED.name(),

                        "version",
                        previous.version() + 1,

                        "replayExecutionId",
                        replacement.getExecutionId()
                                   .toString(),

                        "replayedAt",
                        replayedAt.toString()
                )
        );

        audit.setMetadata(

                Map.of(
                        "jobId",
                        original.getJobId(),

                        "originalExecutionId",
                        original.getExecutionId()
                                .toString(),

                        "replayExecutionId",
                        replacement.getExecutionId()
                                   .toString(),

                        "replayRequestId",
                        requestId.toString()
                )
        );

        auditWriter.append(audit);
    }

    private void recordCreation(

            AppUser actor,

            JobExecution original,

            JobExecution replacement,

            UUID requestId,

            Instant replayedAt

    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(
                AuditActorType.USER
        );

        audit.setActorUserId(
                actor.getId()
        );

        audit.setActorIdentifier(
                "user:" + actor.getId()
        );

        audit.setAction(
                "EXECUTION_CREATED"
        );

        audit.setResourceType(
                "EXECUTION"
        );

        audit.setResourceId(
                replacement.getExecutionId()
                           .toString()
        );

        audit.setOutcome(
                AuditOutcome.SUCCESS
        );

        audit.setDescription(
                "Execution created by dead-letter replay"
        );

        audit.setNewState(

                Map.of(

                        "status",
                        replacement.getStatus().name(),

                        "attemptCount",
                        replacement.getAttemptCount(),

                        "version",
                        replacement.getVersion(),

                        "scheduledAt",
                        replacement.getScheduledAt()
                                   .toString()
                )
        );

        audit.setMetadata(

                Map.of(

                        "jobId",
                        replacement.getJobId(),

                        "originalExecutionId",
                        original.getExecutionId()
                                .toString(),

                        "replayRequestId",
                        requestId.toString(),

                        "replay",
                        true
                )
        );

        auditWriter.append(audit);

        lifecycleEvents.appendExecution(

                EventType.EXECUTION_CREATED,

                replacement,

                replayedAt
        );
    }


    private static void validateOriginal(

            JobExecution original,

            DeadLetterEntry entry

    ) {

        if (original.getStatus()
                    != ExecutionStatus.DEAD_LETTER

                || !Objects.equals(
                        original.getJobId(),
                        entry.jobId()
                )

                || !Objects.equals(
                        original.getCompletedAt(),
                        entry.deadLetteredAt()
                )

                || original.getNextRetryAt() != null) {

            throw new IllegalStateException(
                    "Inconsistent original dead-letter execution"
            );
        }
    }


    private static void validateRequest(

            UUID originalExecutionId,

            ReplayRequest request

    ) {

        UUID nil = new UUID(0L, 0L);

        if (originalExecutionId == null

                || nil.equals(originalExecutionId)

                || request == null

                || request.requestId() == null

                || nil.equals(request.requestId())

                || request.expectedVersion() < 0) {

            throw DeadLetterException.invalidQuery();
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

        AppUser actor = users.findById(userId)
                .orElseThrow(
                        DeadLetterException::forbidden
                );

        /*
         * Serialize privileged replay authorization
         * with concurrent account deactivation and
         * role modification.
         *
         * Refresh after obtaining the account lock
         * to avoid authorizing against stale state.
         *
         * The lock is retained until the replay
         * transaction commits or rolls back.
         */
        try {

            entityManager.refresh(
                    actor,
                    LockModeType.PESSIMISTIC_READ
            );

        } catch (EntityNotFoundException exception) {

            throw DeadLetterException.forbidden();
        }

        if (!actor.isEnabled()

                || (
                    actor.getRole() != UserRole.ADMIN

                    && actor.getRole() != UserRole.OPERATOR
                )) {

            throw DeadLetterException.forbidden();
        }

        return actor;
    }
}
