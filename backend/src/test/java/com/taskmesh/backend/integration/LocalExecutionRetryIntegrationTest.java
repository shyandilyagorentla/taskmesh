package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.execution.*;
import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class LocalExecutionRetryIntegrationTest
        extends ExecutionOutcomeRegressionSupport {

    @org.springframework.beans.factory.annotation.Autowired
    private ExecutionQueueService retryQueue;

    private static final Instant FINISHED_AT =
            START.plusSeconds(5);

    private HandlerExecutionOutcome failure(
            JobHandlerException.Code code
    ) {

        return HandlerExecutionOutcome.failure(
                code,
                "Controlled local retry test"
        );
    }

    private void fail(
            ExecutionLifecycleService.ClaimedExecution claim,
            JobHandlerException.Code code
    ) {

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,
                complete(
                        claim,
                        failure(code)
                )
        );
    }

    private boolean schedule(
            ExecutionLifecycleService.ClaimedExecution claim,
            Instant referenceTime
    ) {

        return lifecycleService.scheduleRetry(
                claim.jobId(),
                claim.id(),
                referenceTime
        );
    }

    private long retryEvents(
            ExecutionLifecycleService.ClaimedExecution claim
    ) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)

                FROM outbox_events

                WHERE aggregate_type = 'EXECUTION'

                  AND aggregate_id = ?

                  AND event_type =
                      'EXECUTION_RETRY_SCHEDULED'
                """,

                Long.class,

                claim.executionId().toString()
        );
    }

    private ExecutionLifecycleService.ClaimedExecution
    createConfiguredClaim(
            ExecutionRetryConfiguration configuration
    ) {

        var job = createStoredJob(
                JobStatus.ACTIVE
        );

        JobExecution execution = new JobExecution();

        execution.setJobId(job.getId());
        execution.setTriggeredBy(actor.getId());

        execution.setTriggerType(
                TriggerType.MANUAL
        );

        execution.setJobType(
                JobType.SIMULATION
        );

        execution.setPriority(
                JobPriority.NORMAL
        );

        execution.setPayload(
                Map.of("durationMs", 0)
        );

        execution.setTimeoutSeconds(120);

        execution.setMaxRetries(
                configuration.maxRetries()
        );

        execution.setRetryDelaySeconds(
                configuration.initialDelaySeconds()
        );

        execution.setRetryStrategy(
                configuration.strategy()
        );

        execution.setRetryMaxDelaySeconds(
                configuration.maxDelaySeconds()
        );

        execution.setRetryJitterPercent(
                configuration.jitterPercent()
        );

        execution.setScheduledAt(START);

        execution.setAvailableAt(START);

        execution = executionRepository
                .saveAndFlush(execution);

        assertTrue(
                lifecycleService.enqueue(
                        execution.getJobId(),
                        execution.getId(),
                        START
                )
        );

        return lifecycleService.claim(
                execution.getJobId(),
                execution.getId(),
                START
        ).orElseThrow();
    }

    @Test
    void shouldPersistFixedRetryWithoutConsumingAttempt() {

        var claim = createClaim(2);

        fail(
                claim,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        var failed = reload(claim);

        assertEquals(
                ExecutionStatus.FAILED,
                failed.getStatus()
        );

        assertNull(
                failed.getNextRetryAt()
        );

        assertTrue(
                schedule(claim, FINISHED_AT)
        );

        var scheduled = reload(claim);

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                scheduled.getStatus()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                scheduled.getExecutionEngine()
        );

        assertEquals(
                FINISHED_AT.plusSeconds(15),
                scheduled.getNextRetryAt()
        );

        assertEquals(
                scheduled.getNextRetryAt(),
                scheduled.getAvailableAt()
        );

        assertEquals(
                1,
                scheduled.getAttemptCount()
        );

        assertEquals(
                failed.getVersion() + 1,
                scheduled.getVersion()
        );

        assertNull(
                scheduled.getCompletedAt()
        );

        assertEquals(
                1L,
                auditCount(
                        claim,
                        "EXECUTION_FAILED"
                )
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
                retryEvents(claim)
        );

        // A repeated scheduling request must not
        // change the persisted retry timestamp.

        assertFalse(
                schedule(
                        claim,
                        FINISHED_AT.plusSeconds(10)
                )
        );

        var repeated = reload(claim);

        assertEquals(
                scheduled.getNextRetryAt(),
                repeated.getNextRetryAt()
        );

        assertEquals(
                scheduled.getVersion(),
                repeated.getVersion()
        );

        assertEquals(
                1L,
                retryEvents(claim)
        );
    }

    @Test
    void shouldScheduleRetryAfterLocalTimeout() {

        var claim = createClaim(2);

        fail(
                claim,
                JobHandlerException.Code.TIMED_OUT
        );

        assertEquals(
                ExecutionStatus.TIMED_OUT,
                reload(claim).getStatus()
        );

        assertTrue(
                schedule(claim, FINISHED_AT)
        );

        var scheduled = reload(claim);

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                scheduled.getStatus()
        );

        assertEquals(
                FINISHED_AT.plusSeconds(15),
                scheduled.getNextRetryAt()
        );

        assertEquals(
                1,
                scheduled.getAttemptCount()
        );

        assertEquals(
                1L,
                retryEvents(claim)
        );

        assertEquals(
                1L,
                auditCount(
                        claim,
                        "EXECUTION_TIMED_OUT"
                )
        );
    }

    @Test
    void shouldPersistBoundedExponentialJitterWithoutResampling() {

        var claim = createConfiguredClaim(
                new ExecutionRetryConfiguration(
                        RetryStrategy.EXPONENTIAL,
                        3,
                        10,
                        12,
                        50
                )
        );

        fail(
                claim,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        assertTrue(
                schedule(claim, FINISHED_AT)
        );

        var scheduled = reload(claim);

        Instant retryAt =
                scheduled.getNextRetryAt();

        assertFalse(
                retryAt.isBefore(
                        FINISHED_AT.plusSeconds(10)
                )
        );

        assertFalse(
                retryAt.isAfter(
                        FINISHED_AT.plusSeconds(12)
                )
        );

        assertEquals(
                retryAt,
                scheduled.getAvailableAt()
        );

        for (int i = 1; i <= 5; i++) {

            assertFalse(
                    schedule(
                            claim,
                            FINISHED_AT.plusSeconds(i)
                    )
            );

            assertEquals(
                    retryAt,
                    reload(claim).getNextRetryAt()
            );
        }

        assertEquals(
                1L,
                retryEvents(claim)
        );
    }

    @Test
    void shouldDeferSchedulingUntilPausedJobResumes() {

        var claim = createClaim(2);

        fail(
                claim,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        var job = jobRepository.findById(
                claim.jobId()
        ).orElseThrow();

        job.setStatus(JobStatus.PAUSED);

        jobRepository.saveAndFlush(job);

        var before = reload(claim);

        assertFalse(
                schedule(claim, FINISHED_AT)
        );

        var paused = reload(claim);

        assertEquals(
                ExecutionStatus.FAILED,
                paused.getStatus()
        );

        assertNull(paused.getNextRetryAt());

        assertEquals(
                before.getVersion(),
                paused.getVersion()
        );

        assertEquals(
                0L,
                retryEvents(claim)
        );

        job = jobRepository.findById(
                claim.jobId()
        ).orElseThrow();

        job.setStatus(JobStatus.ACTIVE);

        jobRepository.saveAndFlush(job);

        Instant resumedAt =
                FINISHED_AT.plusSeconds(30);

        assertTrue(
                schedule(claim, resumedAt)
        );

        assertEquals(
                resumedAt.plusSeconds(15),
                reload(claim).getNextRetryAt()
        );
    }

    @Test
    void shouldRejectPermanentAndExhaustedFailures() {

        var exhausted = createClaim(0);

        fail(
                exhausted,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        var permanent = createClaim(3);

        fail(
                permanent,
                JobHandlerException.Code.PERMANENT_FAILURE
        );

        for (var claim : java.util.List.of(
                exhausted,
                permanent
        )) {

            assertEquals(
                    ExecutionStatus.DEAD_LETTER,
                    reload(claim).getStatus()
            );

            assertFalse(
                    schedule(claim, FINISHED_AT)
            );

            assertNull(
                    reload(claim).getNextRetryAt()
            );

            assertEquals(
                    0L,
                    retryEvents(claim)
            );
        }
    }

    @Test
    void shouldRejectRunningAndCancelledExecutions() {

        var running = createClaim(2);

        assertFalse(
                schedule(running, FINISHED_AT)
        );

        assertEquals(
                ExecutionStatus.RUNNING,
                reload(running).getStatus()
        );

        var cancelled = createClaim(2);

        fail(
                cancelled,
                JobHandlerException.Code.CANCELLED
        );

        assertFalse(
                schedule(cancelled, FINISHED_AT)
        );

        assertEquals(
                ExecutionStatus.CANCELLED,
                reload(cancelled).getStatus()
        );

        assertNull(
                reload(cancelled).getNextRetryAt()
        );

        assertEquals(
                0L,
                retryEvents(running)
        );

        assertEquals(
                0L,
                retryEvents(cancelled)
        );
    }


    private boolean requeue(
            ExecutionLifecycleService.ClaimedExecution claim,
            Instant referenceTime
    ) {

        return lifecycleService.requeueRetry(
                claim.jobId(),
                claim.id(),
                referenceTime
        );
    }

    private ExecutionLifecycleService.ClaimedExecution
    claimRetry(
            ExecutionLifecycleService.ClaimedExecution previous,
            Instant referenceTime
    ) {

        return lifecycleService.claim(
                previous.jobId(),
                previous.id(),
                referenceTime
        ).orElseThrow();
    }

    private long queuedEvents(
            ExecutionLifecycleService.ClaimedExecution claim
    ) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)

                FROM outbox_events

                WHERE aggregate_type = 'EXECUTION'

                  AND aggregate_id = ?

                  AND event_type = 'EXECUTION_QUEUED'
                """,

                Long.class,

                claim.executionId().toString()
        );
    }

    @Test
    void shouldRequeueExactlyAtRetryTimestamp() {

        var claim = createClaim(2);

        fail(
                claim,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        assertTrue(
                schedule(claim, FINISHED_AT)
        );

        var scheduled = reload(claim);

        Instant dueAt =
                scheduled.getNextRetryAt();

        assertFalse(
                requeue(
                        claim,
                        dueAt.minusNanos(1000)
                )
        );

        assertTrue(
                lifecycleService.claim(
                        claim.jobId(),
                        claim.id(),
                        dueAt.minusNanos(1000)
                ).isEmpty()
        );

        assertEquals(
                scheduled.getVersion(),
                reload(claim).getVersion()
        );

        assertEquals(
                1L,
                queuedEvents(claim)
        );

        assertTrue(
                requeue(claim, dueAt)
        );

        var queued = reload(claim);

        assertEquals(
                ExecutionStatus.QUEUED,
                queued.getStatus()
        );

        assertEquals(
                dueAt,
                queued.getQueuedAt()
        );

        assertEquals(
                dueAt,
                queued.getAvailableAt()
        );

        assertEquals(
                1,
                queued.getAttemptCount()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                queued.getExecutionEngine()
        );

        assertEquals(
                scheduled.getVersion() + 1,
                queued.getVersion()
        );

        assertNull(queued.getStartedAt());

        assertNull(queued.getCompletedAt());

        assertNull(queued.getNextRetryAt());

        assertNull(queued.getErrorMessage());

        assertNull(queued.getResultPayload());

        assertEquals(
                2L,
                queuedEvents(claim)
        );

        assertEquals(
                2L,
                auditCount(
                        claim,
                        "EXECUTION_QUEUED"
                )
        );

        // Repeating the operation must not generate
        // another queue transition or event.

        assertFalse(
                requeue(
                        claim,
                        dueAt.plusSeconds(1)
                )
        );

        assertEquals(
                queued.getVersion(),
                reload(claim).getVersion()
        );

        assertEquals(
                2L,
                queuedEvents(claim)
        );
    }

    @Test
    void shouldRequireBothRetryTimestampsToBeDue() {

        var claim = createClaim(2);

        fail(
                claim,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        assertTrue(
                schedule(claim, FINISHED_AT)
        );

        var execution = reload(claim);

        Instant dueAt =
                execution.getNextRetryAt();

        // Controlled fixture:
        // retry timestamp due, availability not due.

        execution.setAvailableAt(
                dueAt.plusSeconds(10)
        );

        executionRepository.saveAndFlush(
                execution
        );

        assertFalse(
                requeue(claim, dueAt)
        );

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                reload(claim).getStatus()
        );

        // Reverse the independent timestamps.

        execution = reload(claim);

        execution.setAvailableAt(dueAt);

        execution.setNextRetryAt(
                dueAt.plusSeconds(10)
        );

        executionRepository.saveAndFlush(
                execution
        );

        assertFalse(
                requeue(claim, dueAt)
        );

        assertTrue(
                requeue(
                        claim,
                        dueAt.plusSeconds(10)
                )
        );

        assertEquals(
                ExecutionStatus.QUEUED,
                reload(claim).getStatus()
        );

        assertEquals(
                1,
                reload(claim).getAttemptCount()
        );

        assertEquals(
                2L,
                queuedEvents(claim)
        );
    }

    @Test
    void shouldDeferDueRetryWhileParentJobIsPaused() {

        var claim = createClaim(2);

        fail(
                claim,
                JobHandlerException.Code.TIMED_OUT
        );

        assertTrue(
                schedule(claim, FINISHED_AT)
        );

        var scheduled = reload(claim);

        Instant dueAt =
                scheduled.getNextRetryAt();

        var job = jobRepository.findById(
                claim.jobId()
        ).orElseThrow();

        job.setStatus(JobStatus.PAUSED);

        jobRepository.saveAndFlush(job);

        assertFalse(
                requeue(
                        claim,
                        dueAt.plusSeconds(30)
                )
        );

        assertEquals(
                scheduled.getVersion(),
                reload(claim).getVersion()
        );

        assertEquals(
                dueAt,
                reload(claim).getNextRetryAt()
        );

        job = jobRepository.findById(
                claim.jobId()
        ).orElseThrow();

        job.setStatus(JobStatus.ACTIVE);

        jobRepository.saveAndFlush(job);

        assertTrue(
                requeue(
                        claim,
                        dueAt.plusSeconds(30)
                )
        );

        assertEquals(
                ExecutionStatus.QUEUED,
                reload(claim).getStatus()
        );

        assertEquals(
                1,
                reload(claim).getAttemptCount()
        );
    }

    @Test
    void shouldCompleteRetriedExecutionSuccessfully() {

        var first = createClaim(2);

        fail(
                first,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        assertTrue(
                schedule(first, FINISHED_AT)
        );

        Instant dueAt =
                reload(first).getNextRetryAt();

        assertTrue(
                requeue(first, dueAt)
        );

        var second = claimRetry(
                first,
                dueAt
        );

        assertEquals(
                first.executionId(),
                second.executionId()
        );

        assertEquals(
                2,
                second.attemptNumber()
        );

        assertTrue(
                second.version() > first.version()
        );

        var success =
                HandlerExecutionOutcome.success(
                        JobHandlerResult.success(
                                Map.of("retried", true)
                        )
                );

        // Completion from the previous claim
        // must never overwrite the new attempt.

        assertEquals(
                ExecutionOutcomeService.Result.STALE_OR_MISSING,

                outcomeService.complete(
                        first,
                        success,
                        dueAt.plusSeconds(1)
                )
        );

        assertEquals(
                ExecutionStatus.RUNNING,
                reload(second).getStatus()
        );

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                outcomeService.complete(
                        second,
                        success,
                        dueAt.plusSeconds(2)
                )
        );

        var completed = reload(second);

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                completed.getStatus()
        );

        assertEquals(
                2,
                completed.getAttemptCount()
        );

        assertEquals(
                dueAt.plusSeconds(2),
                completed.getCompletedAt()
        );

        assertNull(completed.getNextRetryAt());

        assertNull(completed.getErrorMessage());

        assertEquals(
                2L,
                auditCount(
                        second,
                        "EXECUTION_STARTED"
                )
        );

        assertEquals(
                1L,
                auditCount(
                        second,
                        "EXECUTION_SUCCEEDED"
                )
        );

        assertEquals(
                1L,
                retryEvents(second)
        );
    }

    @Test
    void shouldEnforceMaximumAttemptsAcrossExponentialRetries() {

        var claim = createConfiguredClaim(
                new ExecutionRetryConfiguration(
                        RetryStrategy.EXPONENTIAL,
                        2,
                        10,
                        15,
                        0
                )
        );

        long[] expectedDelays = {10, 15};

        Instant finishedAt = FINISHED_AT;

        for (long expectedDelay : expectedDelays) {

            assertEquals(
                    ExecutionOutcomeService.Result.APPLIED,

                    outcomeService.complete(
                            claim,

                            failure(
                                    JobHandlerException.Code
                                            .TRANSIENT_FAILURE
                            ),

                            finishedAt
                    )
            );

            assertTrue(
                    schedule(claim, finishedAt)
            );

            Instant dueAt =
                    reload(claim).getNextRetryAt();

            assertEquals(
                    finishedAt.plusSeconds(expectedDelay),
                    dueAt
            );

            assertTrue(
                    requeue(claim, dueAt)
            );

            int previousAttempt =
                    claim.attemptNumber();

            assertEquals(
                    previousAttempt,
                    reload(claim).getAttemptCount()
            );

            claim = claimRetry(
                    claim,
                    dueAt
            );

            assertEquals(
                    previousAttempt + 1,
                    claim.attemptNumber()
            );

            finishedAt = dueAt.plusSeconds(5);
        }

        assertEquals(
                3,
                claim.attemptNumber()
        );

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                outcomeService.complete(
                        claim,

                        failure(
                                JobHandlerException.Code
                                        .TRANSIENT_FAILURE
                        ),

                        finishedAt
                )
        );

        var exhausted = reload(claim);

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                exhausted.getStatus()
        );

        assertEquals(
                3,
                exhausted.getAttemptCount()
        );

        assertEquals(
                finishedAt,
                exhausted.getCompletedAt()
        );

        assertNull(
                exhausted.getNextRetryAt()
        );

        assertFalse(
                schedule(
                        claim,
                        finishedAt.plusSeconds(60)
                )
        );

        assertFalse(
                requeue(
                        claim,
                        finishedAt.plusSeconds(60)
                )
        );

        assertTrue(
                lifecycleService.claim(
                        claim.jobId(),
                        claim.id(),
                        finishedAt.plusSeconds(60)
                ).isEmpty()
        );

        assertEquals(
                2L,
                retryEvents(claim)
        );

        assertEquals(
                3L,
                queuedEvents(claim)
        );

        assertEquals(
                3L,
                auditCount(
                        claim,
                        "EXECUTION_STARTED"
                )
        );

        assertEquals(
                1L,
                auditCount(
                        claim,
                        "EXECUTION_DEAD_LETTERED"
                )
        );
    }

    @Test
    void shouldNeverRequeueCancelledRetry() {

        var claim = createClaim(2);

        fail(
                claim,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        assertTrue(
                schedule(claim, FINISHED_AT)
        );

        var scheduled = reload(claim);

        Instant dueAt =
                scheduled.getNextRetryAt();

        // Controlled persisted cancellation fixture.
        // This test exercises the retry service guard,
        // not the REST cancellation endpoint.

        scheduled.transitionTo(
                ExecutionStatus.CANCELLED
        );

        scheduled.setCancellationRequestedAt(
                FINISHED_AT.plusSeconds(1)
        );

        scheduled.setCompletedAt(
                FINISHED_AT.plusSeconds(1)
        );

        scheduled.setNextRetryAt(null);

        executionRepository.saveAndFlush(
                scheduled
        );

        var cancelled = reload(claim);

        assertFalse(
                requeue(
                        claim,
                        dueAt.plusSeconds(10)
                )
        );

        assertFalse(
                schedule(
                        claim,
                        dueAt.plusSeconds(10)
                )
        );

        assertEquals(
                ExecutionStatus.CANCELLED,
                reload(claim).getStatus()
        );

        assertEquals(
                cancelled.getVersion(),
                reload(claim).getVersion()
        );

        assertEquals(
                1,
                reload(claim).getAttemptCount()
        );

        assertEquals(
                1L,
                queuedEvents(claim)
        );
    }



    @Test
    void shouldAdvanceLocalRetriesInBoundedBatches() {

        var first = createClaim(2);

        var second = createClaim(2);

        fail(
                first,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        fail(
                second,
                JobHandlerException.Code.TIMED_OUT
        );

        var firstPass = retryQueue.advanceRetries(
                FINISHED_AT,
                1
        );

        assertEquals(
                1,
                firstPass.scheduling().discovered()
        );

        assertEquals(
                1,
                firstPass.scheduling().advanced()
        );

        assertEquals(
                0,
                firstPass.requeuing().advanced()
        );

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                reload(first).getStatus()
        );

        assertEquals(
                ExecutionStatus.TIMED_OUT,
                reload(second).getStatus()
        );

        var secondPass = retryQueue.advanceRetries(
                FINISHED_AT,
                1
        );

        assertEquals(
                1,
                secondPass.scheduling().advanced()
        );

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                reload(second).getStatus()
        );

        Instant dueAt =
                FINISHED_AT.plusSeconds(15);

        var early = retryQueue.advanceRetries(
                dueAt.minusNanos(1000),
                10
        );

        assertEquals(
                0,
                early.requeuing().advanced()
        );

        var due = retryQueue.advanceRetries(
                dueAt,
                1
        );

        assertEquals(
                1,
                due.requeuing().advanced()
        );

        assertEquals(
                ExecutionStatus.QUEUED,
                reload(first).getStatus()
        );

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                reload(second).getStatus()
        );

        var remaining = retryQueue.advanceRetries(
                dueAt,
                1
        );

        assertEquals(
                1,
                remaining.requeuing().advanced()
        );

        assertEquals(
                ExecutionStatus.QUEUED,
                reload(second).getStatus()
        );

        assertEquals(
                1,
                reload(first).getAttemptCount()
        );

        assertEquals(
                1,
                reload(second).getAttemptCount()
        );

        assertEquals(1L, retryEvents(first));

        assertEquals(1L, retryEvents(second));

        var repeated = retryQueue.advanceRetries(
                dueAt.plusSeconds(1),
                10
        );

        assertEquals(
                0,
                repeated.scheduling().advanced()
        );

        assertEquals(
                0,
                repeated.requeuing().advanced()
        );
    }

    @Test
    void shouldExcludePausedJobsFromRetryDiscovery() {

        var active = createClaim(2);

        var paused = createClaim(2);

        fail(
                active,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        fail(
                paused,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        var job = jobRepository.findById(
                paused.jobId()
        ).orElseThrow();

        job.setStatus(JobStatus.PAUSED);

        jobRepository.saveAndFlush(job);

        var result = retryQueue.advanceRetries(
                FINISHED_AT,
                10
        );

        assertEquals(
                1,
                result.scheduling().discovered()
        );

        assertEquals(
                1,
                result.scheduling().advanced()
        );

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                reload(active).getStatus()
        );

        assertEquals(
                ExecutionStatus.FAILED,
                reload(paused).getStatus()
        );

        assertNull(
                reload(paused).getNextRetryAt()
        );

        job = jobRepository.findById(
                paused.jobId()
        ).orElseThrow();

        job.setStatus(JobStatus.ACTIVE);

        jobRepository.saveAndFlush(job);

        var resumed = retryQueue.advanceRetries(
                FINISHED_AT,
                10
        );

        assertEquals(
                1,
                resumed.scheduling().advanced()
        );

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                reload(paused).getStatus()
        );
    }

    @Test
    void shouldRejectStaleRetryDiscoveryVersions() {

        var claim = createClaim(2);

        fail(
                claim,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        var failed = reload(claim);

        assertFalse(
                lifecycleService.scheduleRetry(
                        claim.jobId(),
                        claim.id(),
                        FINISHED_AT,
                        failed.getVersion() - 1
                )
        );

        assertNull(
                reload(claim).getNextRetryAt()
        );

        assertEquals(
                failed.getVersion(),
                reload(claim).getVersion()
        );

        assertTrue(
                lifecycleService.scheduleRetry(
                        claim.jobId(),
                        claim.id(),
                        FINISHED_AT,
                        failed.getVersion()
                )
        );

        var scheduled = reload(claim);

        Instant dueAt = scheduled.getNextRetryAt();

        assertFalse(
                lifecycleService.requeueRetry(
                        claim.jobId(),
                        claim.id(),
                        dueAt,
                        failed.getVersion()
                )
        );

        assertEquals(
                scheduled.getVersion(),
                reload(claim).getVersion()
        );

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                reload(claim).getStatus()
        );

        assertTrue(
                lifecycleService.requeueRetry(
                        claim.jobId(),
                        claim.id(),
                        dueAt,
                        scheduled.getVersion()
                )
        );

        assertEquals(
                ExecutionStatus.QUEUED,
                reload(claim).getStatus()
        );

        assertEquals(
                1,
                reload(claim).getAttemptCount()
        );

        assertEquals(
                1L,
                retryEvents(claim)
        );
    }



    /**
     * Creates a coordinator without retaining any state
     * from the previous coordinator instance.
     *
     * Transactional lifecycle operations continue to
     * use the Spring-managed service proxy.
     */
    private ExecutionQueueService freshCoordinator() {

        return new ExecutionQueueService(
                jdbcTemplate,
                lifecycleService
        );
    }

    @Test
    void shouldRecoverPendingFailureWithFreshCoordinator() {

        var claim = createClaim(2);

        fail(
                claim,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        var failed = reload(claim);

        assertEquals(
                ExecutionStatus.FAILED,
                failed.getStatus()
        );

        assertNull(failed.getNextRetryAt());

        assertEquals(
                0L,
                retryEvents(claim)
        );

        // Simulate replacement of the coordinator
        // before the failure has been scheduled.

        var replacement = freshCoordinator();

        var recovered = replacement.advanceRetries(
                FINISHED_AT,
                10
        );

        assertEquals(
                1,
                recovered.scheduling().discovered()
        );

        assertEquals(
                1,
                recovered.scheduling().advanced()
        );

        assertEquals(
                0,
                recovered.scheduling().failed()
        );

        var persisted = reload(claim);

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                persisted.getStatus()
        );

        assertEquals(
                FINISHED_AT.plusSeconds(15),
                persisted.getNextRetryAt()
        );

        assertEquals(
                persisted.getNextRetryAt(),
                persisted.getAvailableAt()
        );

        assertEquals(
                failed.getVersion() + 1,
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
                1L,
                retryEvents(claim)
        );

        var repeated = freshCoordinator()
                .advanceRetries(
                        FINISHED_AT.plusSeconds(1),
                        10
                );

        assertEquals(
                0,
                repeated.scheduling().advanced()
        );

        assertEquals(
                persisted.getVersion(),
                reload(claim).getVersion()
        );

        assertEquals(
                persisted.getNextRetryAt(),
                reload(claim).getNextRetryAt()
        );
    }

    @Test
    void shouldRecoverPersistedJitterWithoutResampling() {

        var claim = createConfiguredClaim(
                new ExecutionRetryConfiguration(
                        RetryStrategy.EXPONENTIAL,
                        3,
                        10,
                        20,
                        50
                )
        );

        fail(
                claim,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        assertEquals(
                1,
                freshCoordinator()
                        .advanceRetries(
                                FINISHED_AT,
                                10
                        )
                        .scheduling()
                        .advanced()
        );

        var scheduled = reload(claim);

        Instant persistedRetryAt =
                scheduled.getNextRetryAt();

        assertFalse(
                persistedRetryAt.isBefore(
                        FINISHED_AT.plusSeconds(10)
                )
        );

        assertFalse(
                persistedRetryAt.isAfter(
                        FINISHED_AT.plusSeconds(15)
                )
        );

        // Repeated coordinator replacement must
        // never recalculate the persisted delay.

        for (int replacement = 0;
                replacement < 5;
                replacement++) {

            var result = freshCoordinator()
                    .advanceRetries(
                            persistedRetryAt
                                    .minusNanos(1000),
                            10
                    );

            assertEquals(
                    0,
                    result.scheduling().advanced()
            );

            assertEquals(
                    0,
                    result.requeuing().advanced()
            );

            var unchanged = reload(claim);

            assertEquals(
                    scheduled.getVersion(),
                    unchanged.getVersion()
            );

            assertEquals(
                    persistedRetryAt,
                    unchanged.getNextRetryAt()
            );

            assertEquals(
                    persistedRetryAt,
                    unchanged.getAvailableAt()
            );
        }

        var recovered = freshCoordinator()
                .advanceRetries(
                        persistedRetryAt,
                        10
                );

        assertEquals(
                1,
                recovered.requeuing().advanced()
        );

        var queued = reload(claim);

        assertEquals(
                ExecutionStatus.QUEUED,
                queued.getStatus()
        );

        assertNull(queued.getNextRetryAt());

        assertEquals(
                persistedRetryAt,
                queued.getAvailableAt()
        );

        assertEquals(
                persistedRetryAt,
                queued.getQueuedAt()
        );

        assertEquals(
                1,
                queued.getAttemptCount()
        );

        assertEquals(
                1L,
                retryEvents(claim)
        );

        assertEquals(
                2L,
                queuedEvents(claim)
        );
    }

    @Test
    void shouldRecoverQueuedRetryWithFreshCoordinator() {

        var first = createClaim(2);

        fail(
                first,
                JobHandlerException.Code.TIMED_OUT
        );

        assertTrue(
                schedule(first, FINISHED_AT)
        );

        Instant dueAt =
                reload(first).getNextRetryAt();

        assertTrue(
                requeue(first, dueAt)
        );

        var queued = reload(first);

        assertEquals(
                ExecutionStatus.QUEUED,
                queued.getStatus()
        );

        // Replace the coordinator after requeue
        // has committed but before another claim.

        var replacement = freshCoordinator();

        var recovered = replacement.advanceRetries(
                dueAt,
                10
        );

        assertEquals(
                0,
                recovered.scheduling().advanced()
        );

        assertEquals(
                0,
                recovered.requeuing().advanced()
        );

        var second = replacement.claimNext(
                dueAt,
                10
        ).orElseThrow();

        assertEquals(
                first.executionId(),
                second.executionId()
        );

        assertEquals(
                2,
                second.attemptNumber()
        );

        assertEquals(
                queued.getVersion() + 1,
                second.version()
        );

        var success =
                HandlerExecutionOutcome.success(
                        JobHandlerResult.success(
                                Map.of(
                                        "recovered",
                                        true
                                )
                        )
                );

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                outcomeService.complete(
                        second,
                        success,
                        dueAt.plusSeconds(1)
                )
        );

        var completed = reload(second);

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                completed.getStatus()
        );

        assertEquals(
                2,
                completed.getAttemptCount()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                completed.getExecutionEngine()
        );

        assertNull(completed.getNextRetryAt());

        assertEquals(
                1L,
                retryEvents(second)
        );

        assertEquals(
                2L,
                queuedEvents(second)
        );

        assertEquals(
                2L,
                auditCount(
                        second,
                        "EXECUTION_STARTED"
                )
        );

        assertEquals(
                1L,
                auditCount(
                        second,
                        "EXECUTION_SUCCEEDED"
                )
        );
    }

    @Test
    void shouldRecoverOverdueRetryAfterPausedJobResumes() {

        var claim = createClaim(2);

        fail(
                claim,
                JobHandlerException.Code.TRANSIENT_FAILURE
        );

        assertTrue(
                schedule(claim, FINISHED_AT)
        );

        var scheduled = reload(claim);

        Instant originalRetryAt =
                scheduled.getNextRetryAt();

        var job = jobRepository.findById(
                claim.jobId()
        ).orElseThrow();

        job.setStatus(JobStatus.PAUSED);

        jobRepository.saveAndFlush(job);

        Instant recoveryTime =
                originalRetryAt.plusSeconds(120);

        var pausedRecovery = freshCoordinator()
                .advanceRetries(
                        recoveryTime,
                        10
                );

        assertEquals(
                0,
                pausedRecovery.requeuing().discovered()
        );

        var unchanged = reload(claim);

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                unchanged.getStatus()
        );

        assertEquals(
                originalRetryAt,
                unchanged.getNextRetryAt()
        );

        assertEquals(
                scheduled.getVersion(),
                unchanged.getVersion()
        );

        job = jobRepository.findById(
                claim.jobId()
        ).orElseThrow();

        job.setStatus(JobStatus.ACTIVE);

        jobRepository.saveAndFlush(job);

        var resumed = freshCoordinator()
                .advanceRetries(
                        recoveryTime,
                        10
                );

        assertEquals(
                1,
                resumed.requeuing().advanced()
        );

        var queued = reload(claim);

        assertEquals(
                ExecutionStatus.QUEUED,
                queued.getStatus()
        );

        assertEquals(
                recoveryTime,
                queued.getQueuedAt()
        );

        assertEquals(
                originalRetryAt,
                queued.getAvailableAt()
        );

        assertNull(
                queued.getNextRetryAt()
        );

        assertEquals(
                1,
                queued.getAttemptCount()
        );

        assertEquals(
                1L,
                retryEvents(claim)
        );

        assertEquals(
                2L,
                queuedEvents(claim)
        );
    }

}
