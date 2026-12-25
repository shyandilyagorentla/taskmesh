package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.execution.*;
import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.*;

import jakarta.persistence.EntityManager;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class LocalRetryConcurrencyIntegrationTest
        extends ExecutionOutcomeRegressionSupport {

    private static final Instant FINISHED_AT =
            START.plusSeconds(5);

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private EntityManager entityManager;

    private ExecutionLifecycleService.ClaimedExecution
    createFailedExecution() {

        var claim = createClaim(3);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                complete(
                        claim,

                        HandlerExecutionOutcome.failure(
                                JobHandlerException.Code
                                        .TRANSIENT_FAILURE,

                                "Controlled retry concurrency failure"
                        )
                )
        );

        assertEquals(
                ExecutionStatus.FAILED,
                reload(claim).getStatus()
        );

        return claim;
    }

    private boolean schedule(
            ExecutionLifecycleService.ClaimedExecution claim,
            Instant referenceTime,
            Long expectedVersion
    ) {

        return lifecycleService.scheduleRetry(
                claim.jobId(),
                claim.id(),
                referenceTime,
                expectedVersion
        );
    }

    private boolean requeue(
            ExecutionLifecycleService.ClaimedExecution claim,
            Instant referenceTime,
            Long expectedVersion
    ) {

        return lifecycleService.requeueRetry(
                claim.jobId(),
                claim.id(),
                referenceTime,
                expectedVersion
        );
    }

    private long eventCount(
            ExecutionLifecycleService.ClaimedExecution claim,
            String eventType
    ) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)

                FROM outbox_events

                WHERE aggregate_type = 'EXECUTION'

                  AND aggregate_id = ?

                  AND event_type = ?
                """,

                Long.class,

                claim.executionId().toString(),

                eventType
        );
    }

    private List<Boolean> race(
            Callable<Boolean> firstOperation,
            Callable<Boolean> secondOperation
    ) throws Exception {

        CountDownLatch ready =
                new CountDownLatch(2);

        CountDownLatch start =
                new CountDownLatch(1);

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        try {

            Future<Boolean> first =
                    executor.submit(() -> {

                        ready.countDown();

                        assertTrue(
                                start.await(
                                        10,
                                        TimeUnit.SECONDS
                                )
                        );

                        return firstOperation.call();
                    });

            Future<Boolean> second =
                    executor.submit(() -> {

                        ready.countDown();

                        assertTrue(
                                start.await(
                                        10,
                                        TimeUnit.SECONDS
                                )
                        );

                        return secondOperation.call();
                    });

            assertTrue(
                    ready.await(
                            10,
                            TimeUnit.SECONDS
                    )
            );

            start.countDown();

            return List.of(
                    first.get(
                            30,
                            TimeUnit.SECONDS
                    ),

                    second.get(
                            30,
                            TimeUnit.SECONDS
                    )
            );

        } finally {

            start.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            30,
                            TimeUnit.SECONDS
                    )
            );
        }
    }

    private void assertSingleWinner(
            List<Boolean> results
    ) {

        assertEquals(
                1L,

                results.stream()
                        .filter(Boolean.TRUE::equals)
                        .count()
        );

        assertEquals(
                1L,

                results.stream()
                        .filter(Boolean.FALSE::equals)
                        .count()
        );
    }

    private TransactionTemplate transaction() {

        TransactionTemplate template =
                new TransactionTemplate(
                        transactionManager
                );

        template.setPropagationBehavior(
                TransactionDefinition
                        .PROPAGATION_REQUIRES_NEW
        );

        template.setIsolationLevel(
                TransactionDefinition
                        .ISOLATION_READ_COMMITTED
        );

        template.setTimeout(30);

        return template;
    }

    private void assertUnchanged(
            JobExecution before,
            JobExecution after
    ) {

        assertEquals(
                before.getStatus(),
                after.getStatus()
        );

        assertEquals(
                before.getVersion(),
                after.getVersion()
        );

        assertEquals(
                before.getAttemptCount(),
                after.getAttemptCount()
        );

        assertEquals(
                before.getExecutionEngine(),
                after.getExecutionEngine()
        );

        assertEquals(
                before.getAvailableAt(),
                after.getAvailableAt()
        );

        assertEquals(
                before.getNextRetryAt(),
                after.getNextRetryAt()
        );

        assertEquals(
                before.getStartedAt(),
                after.getStartedAt()
        );

        assertEquals(
                before.getQueuedAt(),
                after.getQueuedAt()
        );

        assertEquals(
                before.getCompletedAt(),
                after.getCompletedAt()
        );

        assertEquals(
                before.getErrorMessage(),
                after.getErrorMessage()
        );

        assertEquals(
                before.getResultPayload(),
                after.getResultPayload()
        );
    }

    @Test
    void shouldScheduleRetryOnlyOnceAcrossConcurrentTransactions()
            throws Exception {

        var claim = createFailedExecution();

        var failed = reload(claim);

        var results = race(

                () -> schedule(
                        claim,
                        FINISHED_AT,
                        failed.getVersion()
                ),

                () -> schedule(
                        claim,
                        FINISHED_AT.plusSeconds(1),
                        failed.getVersion()
                )
        );

        assertSingleWinner(results);

        var persisted = reload(claim);

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                persisted.getStatus()
        );

        assertEquals(
                failed.getVersion() + 1,
                persisted.getVersion()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                persisted.getExecutionEngine()
        );

        assertEquals(
                1,
                persisted.getAttemptCount()
        );

        Instant expected = results.getFirst()

                ? FINISHED_AT.plusSeconds(15)

                : FINISHED_AT.plusSeconds(16);

        assertEquals(
                expected,
                persisted.getNextRetryAt()
        );

        assertEquals(
                expected,
                persisted.getAvailableAt()
        );

        assertEquals(
                1L,

                auditCount(
                        claim,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );

        assertEquals(
                1L,

                eventCount(
                        claim,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );

        assertFalse(
                schedule(
                        claim,
                        FINISHED_AT.plusSeconds(20),
                        failed.getVersion()
                )
        );

        assertUnchanged(
                persisted,
                reload(claim)
        );
    }

    @Test
    void shouldRequeueRetryOnlyOnceAcrossConcurrentTransactions()
            throws Exception {

        var claim = createFailedExecution();

        assertTrue(
                schedule(
                        claim,
                        FINISHED_AT,
                        reload(claim).getVersion()
                )
        );

        var scheduled = reload(claim);

        Instant dueAt =
                scheduled.getNextRetryAt();

        var results = race(

                () -> requeue(
                        claim,
                        dueAt,
                        scheduled.getVersion()
                ),

                () -> requeue(
                        claim,
                        dueAt,
                        scheduled.getVersion()
                )
        );

        assertSingleWinner(results);

        var persisted = reload(claim);

        assertEquals(
                ExecutionStatus.QUEUED,
                persisted.getStatus()
        );

        assertEquals(
                scheduled.getVersion() + 1,
                persisted.getVersion()
        );

        assertEquals(
                1,
                persisted.getAttemptCount()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                persisted.getExecutionEngine()
        );

        assertEquals(
                dueAt,
                persisted.getQueuedAt()
        );

        assertEquals(
                dueAt,
                persisted.getAvailableAt()
        );

        assertNull(persisted.getNextRetryAt());

        assertNull(persisted.getStartedAt());

        assertNull(persisted.getErrorMessage());

        assertEquals(
                2L,

                auditCount(
                        claim,
                        "EXECUTION_QUEUED"
                )
        );

        assertEquals(
                2L,

                eventCount(
                        claim,
                        "EXECUTION_QUEUED"
                )
        );

        assertEquals(
                1L,

                eventCount(
                        claim,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );

        assertFalse(
                requeue(
                        claim,
                        dueAt.plusSeconds(1),
                        scheduled.getVersion()
                )
        );

        assertUnchanged(
                persisted,
                reload(claim)
        );
    }

    @Test
    void shouldRollbackRetrySchedulingWithAuditAndOutbox() {

        var claim = createFailedExecution();

        var failed = reload(claim);

        transaction().executeWithoutResult(
                transaction -> {

                    assertTrue(
                            schedule(
                                    claim,
                                    FINISHED_AT,
                                    failed.getVersion()
                            )
                    );

                    entityManager.flush();

                    assertEquals(
                            ExecutionStatus.RETRY_SCHEDULED,
                            reload(claim).getStatus()
                    );

                    assertEquals(
                            1L,

                            auditCount(
                                    claim,
                                    "EXECUTION_RETRY_SCHEDULED"
                            )
                    );

                    assertEquals(
                            1L,

                            eventCount(
                                    claim,
                                    "EXECUTION_RETRY_SCHEDULED"
                            )
                    );

                    // Roll back after the execution,
                    // audit and outbox writes exist.

                    transaction.setRollbackOnly();
                }
        );

        assertUnchanged(
                failed,
                reload(claim)
        );

        assertNull(
                reload(claim).getNextRetryAt()
        );

        assertEquals(
                0L,

                auditCount(
                        claim,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );

        assertEquals(
                0L,

                eventCount(
                        claim,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );

        // A later transaction must still be able to
        // schedule the previously rolled-back retry.

        assertTrue(
                schedule(
                        claim,
                        FINISHED_AT,
                        failed.getVersion()
                )
        );

        assertEquals(
                FINISHED_AT.plusSeconds(15),
                reload(claim).getNextRetryAt()
        );

        assertEquals(
                failed.getVersion() + 1,
                reload(claim).getVersion()
        );

        assertEquals(
                1L,

                auditCount(
                        claim,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );

        assertEquals(
                1L,

                eventCount(
                        claim,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );
    }

    @Test
    void shouldRollbackRetryRequeueWithAuditAndOutbox() {

        var claim = createFailedExecution();

        assertTrue(
                schedule(
                        claim,
                        FINISHED_AT,
                        reload(claim).getVersion()
                )
        );

        var scheduled = reload(claim);

        Instant dueAt =
                scheduled.getNextRetryAt();

        transaction().executeWithoutResult(
                transaction -> {

                    assertTrue(
                            requeue(
                                    claim,
                                    dueAt,
                                    scheduled.getVersion()
                            )
                    );

                    entityManager.flush();

                    assertEquals(
                            ExecutionStatus.QUEUED,
                            reload(claim).getStatus()
                    );

                    assertNull(
                            reload(claim).getNextRetryAt()
                    );

                    assertEquals(
                            2L,

                            auditCount(
                                    claim,
                                    "EXECUTION_QUEUED"
                            )
                    );

                    assertEquals(
                            2L,

                            eventCount(
                                    claim,
                                    "EXECUTION_QUEUED"
                            )
                    );

                    transaction.setRollbackOnly();
                }
        );

        assertUnchanged(
                scheduled,
                reload(claim)
        );

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                reload(claim).getStatus()
        );

        assertEquals(
                dueAt,
                reload(claim).getNextRetryAt()
        );

        assertEquals(
                1L,

                auditCount(
                        claim,
                        "EXECUTION_QUEUED"
                )
        );

        assertEquals(
                1L,

                eventCount(
                        claim,
                        "EXECUTION_QUEUED"
                )
        );

        assertEquals(
                1L,

                eventCount(
                        claim,
                        "EXECUTION_RETRY_SCHEDULED"
                )
        );

        assertTrue(
                requeue(
                        claim,
                        dueAt,
                        scheduled.getVersion()
                )
        );

        var queued = reload(claim);

        assertEquals(
                ExecutionStatus.QUEUED,
                queued.getStatus()
        );

        assertEquals(
                scheduled.getVersion() + 1,
                queued.getVersion()
        );

        assertEquals(
                1,
                queued.getAttemptCount()
        );

        assertNull(queued.getNextRetryAt());

        assertEquals(
                2L,

                auditCount(
                        claim,
                        "EXECUTION_QUEUED"
                )
        );

        assertEquals(
                2L,

                eventCount(
                        claim,
                        "EXECUTION_QUEUED"
                )
        );
    }
}
