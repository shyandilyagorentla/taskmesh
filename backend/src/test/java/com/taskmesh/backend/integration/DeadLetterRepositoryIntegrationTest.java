package com.taskmesh.backend.integration;

import com.taskmesh.backend.deadletter.*;
import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.execution.*;
import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class DeadLetterRepositoryIntegrationTest
        extends ExecutionOutcomeRegressionSupport {

    private static final Instant FAILED_AT =
            START.plusSeconds(5);

    @Autowired
    private DeadLetterRepository deadLetters;

    @Autowired
    private PlatformTransactionManager transactionManager;


    private ExecutionLifecycleService.ClaimedExecution
    deadLetter() {

        var claim = createClaim(0);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                complete(
                        claim,

                        HandlerExecutionOutcome.failure(
                                JobHandlerException.Code
                                        .TRANSIENT_FAILURE,

                                "Repository integration failure"
                        )
                )
        );

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                reload(claim).getStatus()
        );

        return claim;
    }


    private DeadLetterEntry entry(long id) {

        return deadLetters.findByExecutionRowId(id)
                .orElseThrow();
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


    private boolean markReplayed(

            long original,

            long replacement,

            UUID requestId,

            long version

    ) {

        return deadLetters.markReplayed(

                original,

                replacement,

                actor.getId(),

                requestId,

                FAILED_AT.plusSeconds(1),

                version
        );
    }


    private TransactionTemplate transaction() {

        return new TransactionTemplate(
                transactionManager
        );
    }


    private List<Long> ids(
            DeadLetterRepository.Page page
    ) {

        return page.entries()
                .stream()
                .map(
                        DeadLetterEntry::executionRowId
                )
                .toList();
    }


    @Test
    void shouldFindDeadLetterByBothExecutionIdentities() {

        var claim = deadLetter();

        var byRowId = deadLetters
                .findByExecutionRowId(
                        claim.id()
                )
                .orElseThrow();

        var byUuid = deadLetters
                .findByExecutionId(
                        claim.executionId()
                )
                .orElseThrow();

        assertEquals(byRowId, byUuid);

        assertEquals(
                claim.id().longValue(),
                byRowId.executionRowId()
        );

        assertEquals(
                claim.jobId().longValue(),
                byRowId.jobId()
        );

        assertEquals(
                FAILED_AT,
                byRowId.deadLetteredAt()
        );

        assertTrue(byRowId.isOpen());

        assertEquals(0L, byRowId.version());

        assertNull(
                byRowId.replayExecutionRowId()
        );

        assertNull(
                byRowId.replayRequestedBy()
        );

        assertNull(
                byRowId.replayRequestId()
        );

        assertNull(
                byRowId.replayedAt()
        );
    }


    @Test
    void shouldReturnEmptyForMissingOrNonDeadLetterExecutions() {

        var running = createClaim(2);

        assertTrue(
                deadLetters.findByExecutionRowId(
                        running.id()
                ).isEmpty()
        );

        assertTrue(
                deadLetters.findByExecutionId(
                        running.executionId()
                ).isEmpty()
        );

        assertTrue(
                deadLetters.findByExecutionRowId(
                        Long.MAX_VALUE
                ).isEmpty()
        );

        assertTrue(
                deadLetters.findByExecutionId(
                        UUID.randomUUID()
                ).isEmpty()
        );

        assertTrue(
                deadLetters.findByReplayRequestId(
                        UUID.randomUUID()
                ).isEmpty()
        );
    }


    @Test
    void shouldFilterByStatusJobAndOwner() {

        var first = deadLetter();

        var second = deadLetter();

        var target =
                createReplayTarget(first.jobId());

        assertTrue(
                Boolean.TRUE.equals(
                        transaction().execute(status ->
                                markReplayed(
                                        first.id(),
                                        target.getId(),
                                        UUID.randomUUID(),
                                        0L
                                )
                        )
                )
        );

        var all = deadLetters.findPage(
                null,
                null,
                actor.getId(),
                null,
                100
        );

        assertEquals(
                List.of(second.id(), first.id()),
                ids(all)
        );

        var open = deadLetters.findPage(
                DeadLetterStatus.OPEN,
                null,
                actor.getId(),
                null,
                100
        );

        assertEquals(
                List.of(second.id()),
                ids(open)
        );

        var replayed = deadLetters.findPage(
                DeadLetterStatus.REPLAYED,
                null,
                actor.getId(),
                null,
                100
        );

        assertEquals(
                List.of(first.id()),
                ids(replayed)
        );

        var byJob = deadLetters.findPage(
                null,
                first.jobId(),
                actor.getId(),
                null,
                100
        );

        assertEquals(
                List.of(first.id()),
                ids(byJob)
        );

        var mismatchedOwner = deadLetters.findPage(
                null,
                first.jobId(),
                Long.MAX_VALUE,
                null,
                100
        );

        assertTrue(
                mismatchedOwner.entries().isEmpty()
        );

        var mismatchedStatus = deadLetters.findPage(
                DeadLetterStatus.OPEN,
                first.jobId(),
                actor.getId(),
                null,
                100
        );

        assertTrue(
                mismatchedStatus.entries().isEmpty()
        );
    }


    @Test
    void shouldPaginateEqualTimestampsWithoutDuplicates() {

        var first = deadLetter();

        var second = deadLetter();

        var third = deadLetter();

        var fourth = deadLetter();

        var fifth = deadLetter();

        var pageOne = deadLetters.findPage(
                DeadLetterStatus.OPEN,
                null,
                actor.getId(),
                null,
                2
        );

        assertEquals(
                List.of(fifth.id(), fourth.id()),
                ids(pageOne)
        );

        assertTrue(pageOne.hasMore());

        assertNotNull(pageOne.nextCursor());

        assertEquals(
                fourth.id().longValue(),
                pageOne.nextCursor().executionRowId()
        );

        assertEquals(
                FAILED_AT,
                pageOne.nextCursor().deadLetteredAt()
        );

        var pageTwo = deadLetters.findPage(
                DeadLetterStatus.OPEN,
                null,
                actor.getId(),
                pageOne.nextCursor(),
                2
        );

        assertEquals(
                List.of(third.id(), second.id()),
                ids(pageTwo)
        );

        assertTrue(pageTwo.hasMore());

        var pageThree = deadLetters.findPage(
                DeadLetterStatus.OPEN,
                null,
                actor.getId(),
                pageTwo.nextCursor(),
                2
        );

        assertEquals(
                List.of(first.id()),
                ids(pageThree)
        );

        assertFalse(pageThree.hasMore());

        assertNull(pageThree.nextCursor());

        assertThrows(
                UnsupportedOperationException.class,
                () -> pageOne.entries().clear()
        );

        var exhausted = deadLetters.findPage(
                DeadLetterStatus.OPEN,
                null,
                actor.getId(),

                new DeadLetterRepository.Cursor(
                        FAILED_AT,
                        first.id()
                ),

                2
        );

        assertTrue(exhausted.entries().isEmpty());

        assertFalse(exhausted.hasMore());
    }



    private void assertInvalidRepositoryArgument(
            org.junit.jupiter.api.function.Executable operation
    ) {

        var exception = assertThrows(
                org.springframework.dao
                        .InvalidDataAccessApiUsageException.class,
                operation
        );

        assertInstanceOf(
                IllegalArgumentException.class,
                exception.getCause()
        );
    }

    @Test
    void shouldRejectInvalidRepositoryArguments() {

        assertInvalidRepositoryArgument(
                () -> deadLetters.findPage(
                        null,
                        null,
                        null,
                        null,
                        0
                )
        );

        assertInvalidRepositoryArgument(
                () -> deadLetters.findPage(
                        null,
                        null,
                        null,
                        null,
                        101
                )
        );

        assertInvalidRepositoryArgument(
                () -> deadLetters.findPage(
                        null,
                        -1L,
                        null,
                        null,
                        10
                )
        );

        assertInvalidRepositoryArgument(
                () -> deadLetters.findPage(
                        null,
                        null,
                        0L,
                        null,
                        10
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new DeadLetterRepository.Cursor(
                        FAILED_AT,
                        0L
                )
        );

        assertInvalidRepositoryArgument(
                () -> deadLetters.findByExecutionRowId(0)
        );

        assertInvalidRepositoryArgument(
                () -> deadLetters.findByExecutionId(
                        new UUID(0L, 0L)
                )
        );

        assertInvalidRepositoryArgument(
                () -> deadLetters.findByReplayRequestId(
                        new UUID(0L, 0L)
                )
        );
    }


    @Test
    void shouldRequireTransactionForLockingAndReplayUpdates() {

        var original = deadLetter();

        var target = createReplayTarget(
                original.jobId()
        );

        assertThrows(
                IllegalTransactionStateException.class,

                () -> deadLetters.lockByExecutionRowId(
                        original.id()
                )
        );

        assertThrows(
                IllegalTransactionStateException.class,

                () -> markReplayed(
                        original.id(),
                        target.getId(),
                        UUID.randomUUID(),
                        0L
                )
        );

        transaction().executeWithoutResult(status -> {

            // Follow the production lock hierarchy.

            jdbcTemplate.queryForObject(
                    """
                    SELECT id

                    FROM jobs

                    WHERE id = ?

                    FOR UPDATE
                    """,

                    Long.class,

                    original.jobId()
            );

            jdbcTemplate.queryForObject(
                    """
                    SELECT id

                    FROM job_executions

                    WHERE id = ?

                    FOR UPDATE
                    """,

                    Long.class,

                    original.id()
            );

            var locked = deadLetters
                    .lockByExecutionRowId(
                            original.id()
                    )
                    .orElseThrow();

            assertEquals(
                    entry(original.id()),
                    locked
            );

            assertTrue(locked.isOpen());
        });
    }


    @Test
    void shouldPersistReplayWithVersionProtection() {

        var original = deadLetter();

        var target = createReplayTarget(
                original.jobId()
        );

        var before = entry(original.id());

        UUID requestId = UUID.randomUUID();

        transaction().executeWithoutResult(status -> {

            // Stale version must not mutate the entry.

            assertFalse(
                    markReplayed(
                            original.id(),
                            target.getId(),
                            requestId,
                            before.version() + 1
                    )
            );

            assertEquals(
                    before,
                    entry(original.id())
            );

            assertTrue(
                    markReplayed(
                            original.id(),
                            target.getId(),
                            requestId,
                            before.version()
                    )
            );

            assertFalse(
                    markReplayed(
                            original.id(),
                            target.getId(),
                            requestId,
                            before.version()
                    )
            );
        });

        var replayed = entry(original.id());

        assertTrue(replayed.isReplayed());

        assertEquals(
                before.version() + 1,
                replayed.version()
        );

        assertEquals(
                before.deadLetteredAt(),
                replayed.deadLetteredAt()
        );

        assertEquals(
                target.getId(),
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
                replayed,

                deadLetters.findByReplayRequestId(
                        requestId
                ).orElseThrow()
        );

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                reload(original).getStatus()
        );

        var replacement = executionRepository
                .findById(target.getId())
                .orElseThrow();

        assertEquals(
                ExecutionStatus.SCHEDULED,
                replacement.getStatus()
        );

        assertEquals(
                0,
                replacement.getAttemptCount()
        );
    }


    @Test
    void shouldRollbackReplayRegistryUpdate() {

        var original = deadLetter();

        var target =
                createReplayTarget(original.jobId());

        var before = entry(original.id());

        UUID requestId = UUID.randomUUID();

        transaction().executeWithoutResult(status -> {

            assertTrue(
                    markReplayed(
                            original.id(),
                            target.getId(),
                            requestId,
                            before.version()
                    )
            );

            assertTrue(
                    entry(original.id()).isReplayed()
            );

            assertTrue(
                    deadLetters.findByReplayRequestId(
                            requestId
                    ).isPresent()
            );

            status.setRollbackOnly();
        });

        assertEquals(
                before,
                entry(original.id())
        );

        assertTrue(
                deadLetters.findByReplayRequestId(
                        requestId
                ).isEmpty()
        );

        assertTrue(
                Boolean.TRUE.equals(
                        transaction().execute(status ->
                                markReplayed(
                                        original.id(),
                                        target.getId(),
                                        requestId,
                                        before.version()
                                )
                        )
                )
        );

        assertTrue(
                entry(original.id()).isReplayed()
        );

        assertEquals(
                before.version() + 1,
                entry(original.id()).version()
        );
    }
}
