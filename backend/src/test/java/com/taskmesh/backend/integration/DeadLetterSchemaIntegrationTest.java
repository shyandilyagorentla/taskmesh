package com.taskmesh.backend.integration;

import com.taskmesh.backend.deadletter.DeadLetterEntry;
import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.execution.*;
import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class DeadLetterSchemaIntegrationTest
        extends ExecutionOutcomeRegressionSupport {

    private static final Instant FAILED_AT =
            START.plusSeconds(5);

    @Autowired
    private PlatformTransactionManager transactionManager;

    private HandlerExecutionOutcome transientFailure() {

        return HandlerExecutionOutcome.failure(
                JobHandlerException.Code.TRANSIENT_FAILURE,
                "Controlled dead-letter integration failure"
        );
    }

    private ExecutionLifecycleService.ClaimedExecution
    deadLetter() {

        var claim = createClaim(0);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                complete(
                        claim,
                        transientFailure()
                )
        );

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                reload(claim).getStatus()
        );

        return claim;
    }

    private long registryCount(long executionRowId) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)

                FROM execution_dead_letters

                WHERE execution_row_id = ?
                """,
                Long.class,
                executionRowId
        );
    }

    private DeadLetterEntry entry(long executionRowId) {

        return jdbcTemplate.queryForObject(
                """
                SELECT *

                FROM execution_dead_letters

                WHERE execution_row_id = ?
                """,

                (rs, rowNumber) -> {

                    OffsetDateTime replayedAt =
                            rs.getObject(
                                    "replayed_at",
                                    OffsetDateTime.class
                            );

                    return new DeadLetterEntry(

                            rs.getLong(
                                    "execution_row_id"
                            ),

                            rs.getLong("job_id"),

                            rs.getObject(
                                    "dead_lettered_at",
                                    OffsetDateTime.class
                            ).toInstant(),

                            DeadLetterStatus.valueOf(
                                    rs.getString("status")
                            ),

                            rs.getObject(
                                    "replay_execution_row_id",
                                    Long.class
                            ),

                            rs.getObject(
                                    "replay_requested_by",
                                    Long.class
                            ),

                            rs.getObject(
                                    "replay_request_id",
                                    UUID.class
                            ),

                            replayedAt == null
                                    ? null
                                    : replayedAt.toInstant(),

                            rs.getLong("version")
                    );
                },

                executionRowId
        );
    }

    private JobExecution createReplayTarget(long jobId) {

        JobExecution execution = new JobExecution();

        execution.setJobId(jobId);

        execution.setTriggeredBy(actor.getId());

        execution.setTriggerType(TriggerType.MANUAL);

        execution.setJobType(JobType.SIMULATION);

        execution.setPriority(JobPriority.NORMAL);

        execution.setPayload(
                Map.of("durationMs", 0)
        );

        execution.setTimeoutSeconds(120);

        execution.setMaxRetries(2);

        execution.setRetryDelaySeconds(15);

        execution.setScheduledAt(
                FAILED_AT.plusSeconds(1)
        );

        execution.setAvailableAt(
                FAILED_AT.plusSeconds(1)
        );

        return executionRepository.saveAndFlush(
                execution
        );
    }

    /**
     * Controlled schema fixture only.
     * Production replay orchestration is implemented later.
     */
    private int bindReplay(
            long original,
            long replacement,
            UUID requestId
    ) {

        return jdbcTemplate.update(
                """
                UPDATE execution_dead_letters

                SET status = 'REPLAYED',

                    replay_execution_row_id = ?,

                    replay_requested_by = ?,

                    replay_request_id = ?,

                    replayed_at = ?,

                    version = version + 1

                WHERE execution_row_id = ?

                  AND status = 'OPEN'
                """,

                replacement,

                actor.getId(),

                requestId,

                OffsetDateTime.ofInstant(
                        FAILED_AT.plusSeconds(1),
                        ZoneOffset.UTC
                ),

                original
        );
    }

    @Test
    void shouldRegisterTerminalFailureAtomically() {

        var claim = deadLetter();

        var original = reload(claim);

        var registered = entry(claim.id());

        assertEquals(
                claim.id().longValue(),
                registered.executionRowId()
        );

        assertEquals(
                claim.jobId().longValue(),
                registered.jobId()
        );

        assertEquals(
                original.getCompletedAt(),
                registered.deadLetteredAt()
        );

        assertEquals(
                FAILED_AT,
                registered.deadLetteredAt()
        );

        assertTrue(registered.isOpen());

        assertFalse(registered.isReplayed());

        assertEquals(0L, registered.version());

        assertNull(registered.replayExecutionRowId());

        assertNull(registered.replayRequestedBy());

        assertNull(registered.replayRequestId());

        assertNull(registered.replayedAt());

        assertEquals(
                ExecutionEngine.LOCAL,
                original.getExecutionEngine()
        );

        assertEquals(
                1,
                original.getAttemptCount()
        );

        // Stale outcome delivery cannot create
        // another registry record.

        assertEquals(
                ExecutionOutcomeService.Result.STALE_OR_MISSING,

                complete(
                        claim,
                        transientFailure()
                )
        );

        assertEquals(
                1L,
                registryCount(claim.id())
        );

        assertEquals(
                registered,
                entry(claim.id())
        );
    }

    @Test
    void shouldNotRegisterRetryableOrCancelledExecutions() {

        var retryable = createClaim(2);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                complete(
                        retryable,
                        transientFailure()
                )
        );

        assertEquals(
                ExecutionStatus.FAILED,
                reload(retryable).getStatus()
        );

        assertEquals(
                0L,
                registryCount(retryable.id())
        );

        assertTrue(
                lifecycleService.scheduleRetry(
                        retryable.jobId(),
                        retryable.id(),
                        FAILED_AT
                )
        );

        assertEquals(
                0L,
                registryCount(retryable.id())
        );

        var cancelled = createClaim(2);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                complete(
                        cancelled,

                        HandlerExecutionOutcome.failure(
                                JobHandlerException.Code.CANCELLED,
                                "Controlled cancellation"
                        )
                )
        );

        assertEquals(
                ExecutionStatus.CANCELLED,
                reload(cancelled).getStatus()
        );

        assertEquals(
                0L,
                registryCount(cancelled.id())
        );
    }

    @Test
    void shouldRollbackRegistrationWithTerminalTransition() {

        var claim = createClaim(0);

        var original = reload(claim);

        TransactionTemplate transaction =
                new TransactionTemplate(
                        transactionManager
                );

        transaction.executeWithoutResult(status -> {

            assertEquals(
                    ExecutionOutcomeService.Result.APPLIED,

                    complete(
                            claim,
                            transientFailure()
                    )
            );

            assertEquals(
                    ExecutionStatus.DEAD_LETTER,
                    reload(claim).getStatus()
            );

            assertEquals(
                    1L,
                    registryCount(claim.id())
            );

            status.setRollbackOnly();
        });

        var restored = reload(claim);

        assertEquals(
                ExecutionStatus.RUNNING,
                restored.getStatus()
        );

        assertEquals(
                original.getVersion(),
                restored.getVersion()
        );

        assertNull(restored.getCompletedAt());

        assertEquals(
                0L,
                registryCount(claim.id())
        );

        // The same outcome can be persisted again.

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                complete(
                        claim,
                        transientFailure()
                )
        );

        assertEquals(
                1L,
                registryCount(claim.id())
        );

        assertTrue(entry(claim.id()).isOpen());
    }

    @Test
    void shouldRejectDuplicateDeadLetterRegistration() {

        var claim = deadLetter();

        var original = entry(claim.id());

        assertThrows(
                DataIntegrityViolationException.class,

                () -> jdbcTemplate.update(
                        """
                        INSERT INTO execution_dead_letters (

                            execution_row_id,

                            job_id,

                            dead_lettered_at
                        )

                        SELECT

                            execution_row_id,

                            job_id,

                            dead_lettered_at

                        FROM execution_dead_letters

                        WHERE execution_row_id = ?
                        """,

                        claim.id()
                )
        );

        assertEquals(
                1L,
                registryCount(claim.id())
        );

        assertEquals(
                original,
                entry(claim.id())
        );
    }

    @Test
    void shouldRejectIncompleteAndInvalidReplayMetadata() {

        var claim = deadLetter();

        var original = entry(claim.id());

        // REPLAYED requires complete metadata.

        assertThrows(
                DataIntegrityViolationException.class,

                () -> jdbcTemplate.update(
                        """
                        UPDATE execution_dead_letters

                        SET status = 'REPLAYED'

                        WHERE execution_row_id = ?
                        """,
                        claim.id()
                )
        );

        // OPEN cannot contain replay metadata.

        assertThrows(
                DataIntegrityViolationException.class,

                () -> jdbcTemplate.update(
                        """
                        UPDATE execution_dead_letters

                        SET replay_request_id = ?

                        WHERE execution_row_id = ?
                        """,
                        UUID.randomUUID(),
                        claim.id()
                )
        );

        // An execution cannot replay itself.

        assertThrows(
                DataIntegrityViolationException.class,

                () -> bindReplay(
                        claim.id(),
                        claim.id(),
                        UUID.randomUUID()
                )
        );

        var replacement =
                createReplayTarget(claim.jobId());

        // Nil UUID is not a valid replay request.

        assertThrows(
                DataIntegrityViolationException.class,

                () -> bindReplay(
                        claim.id(),
                        replacement.getId(),
                        new UUID(0L, 0L)
                )
        );

        assertEquals(
                original,
                entry(claim.id())
        );
    }

    @Test
    void shouldRejectReplayExecutionFromDifferentJob() {

        var original = deadLetter();

        var unrelatedJob = createStoredJob(
                JobStatus.ACTIVE
        );

        var replacement = createReplayTarget(
                unrelatedJob.getId()
        );

        var before = entry(original.id());

        // The lineage foreign key is deferred until
        // commit, so verify the entire transaction.

        assertThrows(
                RuntimeException.class,

                () -> new TransactionTemplate(
                        transactionManager
                ).executeWithoutResult(status -> {

                    assertEquals(
                            1,

                            bindReplay(
                                    original.id(),
                                    replacement.getId(),
                                    UUID.randomUUID()
                            )
                    );

                    // Force deferred FK validation
                    // within the transaction.

                    jdbcTemplate.execute(
                            """
                            SET CONSTRAINTS
                                fk_dead_letters_replay_execution
                            IMMEDIATE
                            """
                    );
                })
        );

        assertEquals(
                before,
                entry(original.id())
        );

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                reload(original).getStatus()
        );
    }

    @Test
    void shouldPersistValidSameJobReplayLineage() {

        var original = deadLetter();

        var replacement =
                createReplayTarget(original.jobId());

        UUID requestId = UUID.randomUUID();

        assertEquals(
                1,

                bindReplay(
                        original.id(),
                        replacement.getId(),
                        requestId
                )
        );

        var replayed = entry(original.id());

        assertTrue(replayed.isReplayed());

        assertFalse(replayed.isOpen());

        assertEquals(
                replacement.getId(),
                replayed.replayExecutionRowId()
        );

        assertEquals(
                actor.getId(),
                replayed.replayRequestedBy()
        );

        assertEquals(
                requestId,
                replayed.replayRequestId()
        );

        assertEquals(
                FAILED_AT.plusSeconds(1),
                replayed.replayedAt()
        );

        assertEquals(
                FAILED_AT,
                replayed.deadLetteredAt()
        );

        assertEquals(
                1L,
                replayed.version()
        );

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                reload(original).getStatus()
        );

        assertEquals(
                1,
                reload(original).getAttemptCount()
        );

        var fresh = executionRepository.findById(
                replacement.getId()
        ).orElseThrow();

        assertEquals(
                ExecutionStatus.SCHEDULED,
                fresh.getStatus()
        );

        assertEquals(
                0,
                fresh.getAttemptCount()
        );

        assertNull(fresh.getExecutionEngine());

        assertEquals(
                0L,
                registryCount(replacement.getId())
        );

        // Already replayed entries cannot be claimed
        // again through the guarded fixture update.

        assertEquals(
                0,

                bindReplay(
                        original.id(),
                        replacement.getId(),
                        requestId
                )
        );

        assertEquals(
                replayed,
                entry(original.id())
        );
    }

    @Test
    void shouldRejectReplayRequestReuseAcrossEntries() {

        var first = deadLetter();

        var second = deadLetter();

        var firstReplacement =
                createReplayTarget(first.jobId());

        var secondReplacement =
                createReplayTarget(second.jobId());

        UUID requestId = UUID.randomUUID();

        assertEquals(
                1,

                bindReplay(
                        first.id(),
                        firstReplacement.getId(),
                        requestId
                )
        );

        assertThrows(
                DataIntegrityViolationException.class,

                () -> bindReplay(
                        second.id(),
                        secondReplacement.getId(),
                        requestId
                )
        );

        assertTrue(entry(first.id()).isReplayed());

        assertTrue(entry(second.id()).isOpen());

        assertNull(
                entry(second.id()).replayExecutionRowId()
        );

        assertEquals(
                0L,
                entry(second.id()).version()
        );
    }
}
