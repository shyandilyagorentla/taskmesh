package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.event.LifecycleEventService;
import com.taskmesh.backend.event.OutboxEventEnvelopeMapper;

import com.taskmesh.backend.execution.ExecutionLifecycleService;
import com.taskmesh.backend.execution.ExecutionOutcomeService;
import com.taskmesh.common.execution.HandlerExecutionOutcome;

import com.taskmesh.backend.repository.OutboxEventRepository;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.execution.JobHandlerException;
import com.taskmesh.common.execution.JobHandlerResult;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
class ExecutionOutboxIntegrationTest
        extends SchedulerRegressionSupport {

    @Autowired
    private ExecutionLifecycleService lifecycleService;

    @Autowired
    private ExecutionOutcomeService outcomeService;

    @Autowired
    private com.taskmesh.backend.execution
            .LocalCancellationMonitor localCancellationMonitor;


    @Autowired
    private OutboxEventRepository outboxRepository;

    @MockitoSpyBean
    private LifecycleEventService lifecycleEvents;

    private JobExecution trigger(Job job)
            throws Exception {

        mockMvc.perform(
                post(
                        "/api/jobs/{jobId}/executions",
                        job.getId()
                )
                .header(
                        "Authorization",
                        "Bearer " + accessToken
                )
        ).andExpect(status().isCreated());

        UUID executionId = jdbcTemplate.queryForObject(
                """
                SELECT execution_id
                FROM job_executions
                WHERE job_id = ?
                ORDER BY id DESC
                LIMIT 1
                """,
                UUID.class,
                job.getId()
        );

        return reload(executionId);
    }

    private JobExecution reload(UUID executionId) {

        return executionRepository
                .findByExecutionId(executionId)
                .orElseThrow();
    }

    private List<String> eventTypes(UUID executionId) {

        return jdbcTemplate.queryForList(
                """
                SELECT event_type
                FROM outbox_events
                WHERE aggregate_type = 'EXECUTION'
                  AND aggregate_id = ?
                ORDER BY id
                """,
                String.class,
                executionId.toString()
        );
    }

    private void assertEvents(
            UUID executionId,
            String... expected
    ) {

        assertEquals(
                List.of(expected),
                eventTypes(executionId)
        );
    }

    private long countExecutionAudits(UUID executionId) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                """,
                Long.class,
                executionId.toString()
        );
    }

    private void assertLatestEventMatchesExecution(
            JobExecution execution
    ) {

        UUID eventId = jdbcTemplate.queryForObject(
                """
                SELECT event_id
                FROM outbox_events
                WHERE aggregate_type = 'EXECUTION'
                  AND aggregate_id = ?
                ORDER BY id DESC
                LIMIT 1
                """,
                UUID.class,
                execution.getExecutionId().toString()
        );

        var stored = outboxRepository
                .findByEventId(eventId)
                .orElseThrow();

        assertEquals(
                OutboxStatus.PENDING,
                stored.getStatus()
        );

        assertEquals(
                "taskmesh.executions.v1",
                stored.getTopic()
        );

        assertEquals(
                execution.getExecutionId().toString(),
                stored.getPartitionKey()
        );

        assertEquals(0, stored.getPublishAttempts());

        var event = OutboxEventEnvelopeMapper
                .toEnvelope(stored);

        var payload = event.payload();

        assertEquals(
                execution.getExecutionId().toString(),
                payload.get("executionId")
        );

        assertEquals(
                execution.getJobId(),
                payload.get("jobId")
        );

        assertEquals(
                execution.getVersion(),
                payload.get("version")
        );

        assertEquals(
                execution.getStatus().name(),
                payload.get("status")
        );

        assertEquals(
                execution.getAttemptCount(),
                payload.get("attemptCount")
        );

        assertEquals(
                execution.getTriggerType().name(),
                payload.get("triggerType")
        );

        assertEquals(
                execution.getCompletedAt() == null
                        ? null
                        : execution.getCompletedAt().toString(),
                payload.get("completedAt")
        );

        assertFalse(payload.containsKey("payload"));
        assertFalse(payload.containsKey("resultPayload"));
        assertFalse(payload.containsKey("errorMessage"));
    }

    private ExecutionLifecycleService.ClaimedExecution
    enqueueAndClaim(JobExecution execution) {

        Instant queuedAt =
                execution.getAvailableAt().plusSeconds(1);

        assertTrue(
                lifecycleService.enqueue(
                        execution.getJobId(),
                        execution.getId(),
                        queuedAt
                )
        );

        var queued = reload(execution.getExecutionId());

        assertEquals(
                ExecutionStatus.QUEUED,
                queued.getStatus()
        );

        assertLatestEventMatchesExecution(queued);

        assertFalse(
                lifecycleService.enqueue(
                        execution.getJobId(),
                        execution.getId(),
                        queuedAt
                )
        );

        var claim = lifecycleService.claim(
                execution.getJobId(),
                execution.getId(),
                queuedAt.plusSeconds(1)
        ).orElseThrow();

        var running = reload(execution.getExecutionId());

        assertEquals(
                ExecutionStatus.RUNNING,
                running.getStatus()
        );

        assertEquals(1, running.getAttemptCount());

        assertLatestEventMatchesExecution(running);

        assertTrue(
                lifecycleService.claim(
                        execution.getJobId(),
                        execution.getId(),
                        claim.startedAt()
                ).isEmpty()
        );

        return claim;
    }

    private HandlerExecutionOutcome success() {

        return new HandlerExecutionOutcome(
                new JobHandlerResult(
                        Map.of("processed", true)
                ),
                null,
                null
        );
    }

    @Test
    void shouldPersistCompleteSuccessfulExecutionEventSequence()
            throws Exception {

        var job = createStoredJob(JobStatus.ACTIVE);
        var execution = trigger(job);

        UUID executionId = execution.getExecutionId();

        assertEvents(
                executionId,
                "EXECUTION_CREATED"
        );

        assertLatestEventMatchesExecution(execution);

        var claim = enqueueAndClaim(execution);

        Instant finishedAt =
                claim.startedAt().plusSeconds(1);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,
                outcomeService.complete(
                        claim,
                        success(),
                        finishedAt
                )
        );

        var completed = reload(executionId);

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                completed.getStatus()
        );

        assertEquals(
                finishedAt,
                completed.getCompletedAt()
        );

        assertNotNull(completed.getResultPayload());

        assertLatestEventMatchesExecution(completed);

        assertEvents(
                executionId,
                "EXECUTION_CREATED",
                "EXECUTION_QUEUED",
                "EXECUTION_STARTED",
                "EXECUTION_SUCCEEDED"
        );

        assertEquals(
                4L,
                countExecutionAudits(executionId)
        );

        assertEquals(
                ExecutionOutcomeService.Result.STALE_OR_MISSING,
                outcomeService.complete(
                        claim,
                        success(),
                        finishedAt
                )
        );

        assertEquals(4, eventTypes(executionId).size());
    }

    @Test
    void shouldPersistCancellationWithoutCreatingDuplicateEvents()
            throws Exception {

        var job = createStoredJob(JobStatus.ACTIVE);
        var execution = trigger(job);

        UUID executionId = execution.getExecutionId();

        mockMvc.perform(
                post(
                        "/api/executions/{id}/cancel",
                        executionId
                )
                .header(
                        "Authorization",
                        "Bearer " + accessToken
                )
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                        """
                        {"expectedVersion": %d}
                        """.formatted(execution.getVersion())
                )
        ).andExpect(status().isOk());

        var cancelled = reload(executionId);

        assertEquals(
                ExecutionStatus.CANCELLED,
                cancelled.getStatus()
        );

        assertNotNull(cancelled.getCompletedAt());

        assertEvents(
                executionId,
                "EXECUTION_CREATED",
                "EXECUTION_CANCELLED"
        );

        assertLatestEventMatchesExecution(cancelled);

        assertFalse(
                lifecycleService.enqueue(
                        job.getId(),
                        cancelled.getId(),
                        Instant.now().plusSeconds(5)
                )
        );

        mockMvc.perform(
                get("/api/executions/{id}", executionId)
                .header(
                        "Authorization",
                        "Bearer " + accessToken
                )
        ).andExpect(status().isOk());

        assertEquals(2, eventTypes(executionId).size());

        assertEquals(
                2L,
                countExecutionAudits(executionId)
        );
    }

    @Test
    void shouldPersistCorrectFailureAndDeadLetterEvents()
            throws Exception {

        record FailureCase(
                JobHandlerException.Code code,
                ExecutionStatus status,
                String eventType
        ) {}

        var cases = List.of(
                new FailureCase(
                        JobHandlerException.Code.TRANSIENT_FAILURE,
                        ExecutionStatus.FAILED,
                        "EXECUTION_FAILED"
                ),
                new FailureCase(
                        JobHandlerException.Code.TIMED_OUT,
                        ExecutionStatus.TIMED_OUT,
                        "EXECUTION_TIMED_OUT"
                ),
                new FailureCase(
                        JobHandlerException.Code.PERMANENT_FAILURE,
                        ExecutionStatus.DEAD_LETTER,
                        "EXECUTION_DEAD_LETTERED"
                ),
                new FailureCase(
                        JobHandlerException.Code.CANCELLED,
                        ExecutionStatus.CANCELLED,
                        "EXECUTION_CANCELLED"
                )
        );

        for (FailureCase item : cases) {

            var job = createStoredJob(JobStatus.ACTIVE);
            var execution = trigger(job);

            var claim = enqueueAndClaim(execution);

            var outcome = new HandlerExecutionOutcome(
                    null,
                    item.code(),
                    "Controlled integration test outcome"
            );

            assertEquals(
                    ExecutionOutcomeService.Result.APPLIED,
                    outcomeService.complete(
                            claim,
                            outcome,
                            claim.startedAt().plusSeconds(1)
                    )
            );

            var persisted = reload(
                    execution.getExecutionId()
            );

            assertEquals(
                    item.status(),
                    persisted.getStatus()
            );

            assertEvents(
                    execution.getExecutionId(),
                    "EXECUTION_CREATED",
                    "EXECUTION_QUEUED",
                    "EXECUTION_STARTED",
                    item.eventType()
            );

            assertLatestEventMatchesExecution(persisted);

            assertEquals(
                    4L,
                    countExecutionAudits(
                            execution.getExecutionId()
                    )
            );
        }
    }

    @Test
    void shouldRollbackOutcomeAuditAndOutboxTogether()
            throws Exception {

        var job = createStoredJob(JobStatus.ACTIVE);
        var execution = trigger(job);
        var claim = enqueueAndClaim(execution);

        UUID executionId = execution.getExecutionId();

        var running = reload(executionId);

        long runningVersion = running.getVersion();

        AtomicReference<EventEnvelope> captured =
                new AtomicReference<>();

        doAnswer(invocation -> {

            EventEnvelope event =
                    (EventEnvelope)
                            invocation.callRealMethod();

            captured.set(event);

            assertTrue(
                    outboxRepository
                            .findByEventId(event.eventId())
                            .isPresent()
            );

            assertEquals(
                    4,
                    eventTypes(executionId).size()
            );

            throw new IllegalStateException(
                    "Controlled execution outbox failure"
            );

        }).when(lifecycleEvents).appendExecution(
                eq(EventType.EXECUTION_SUCCEEDED),
                any(JobExecution.class),
                any(Instant.class)
        );

        Instant finishedAt =
                claim.startedAt().plusSeconds(1);

        var failure = assertThrows(
                IllegalStateException.class,
                () -> outcomeService.complete(
                        claim,
                        success(),
                        finishedAt
                )
        );

        assertEquals(
                "Controlled execution outbox failure",
                failure.getMessage()
        );

        assertNotNull(captured.get());

        var persisted = reload(executionId);

        assertEquals(
                ExecutionStatus.RUNNING,
                persisted.getStatus()
        );

        assertEquals(
                runningVersion,
                persisted.getVersion()
        );

        assertNull(persisted.getCompletedAt());
        assertNull(persisted.getResultPayload());

        assertTrue(
                outboxRepository.findByEventId(
                        captured.get().eventId()
                ).isEmpty()
        );

        assertEquals(
                3L,
                countExecutionAudits(executionId)
        );

        assertEvents(
                executionId,
                "EXECUTION_CREATED",
                "EXECUTION_QUEUED",
                "EXECUTION_STARTED"
        );

        doCallRealMethod()
                .when(lifecycleEvents)
                .appendExecution(
                        eq(EventType.EXECUTION_SUCCEEDED),
                        any(JobExecution.class),
                        any(Instant.class)
                );

        // Retrying outcome persistence must not
        // require executing the handler again.
        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,
                outcomeService.complete(
                        claim,
                        success(),
                        finishedAt
                )
        );

        assertEvents(
                executionId,
                "EXECUTION_CREATED",
                "EXECUTION_QUEUED",
                "EXECUTION_STARTED",
                "EXECUTION_SUCCEEDED"
        );

        assertLatestEventMatchesExecution(
                reload(executionId)
        );
    }


    private JobExecution createRetryCancellationFixture(
            JobHandlerException.Code failureCode,
            boolean scheduleRetry
    ) throws Exception {

        var job = createStoredJob(
                JobStatus.ACTIVE
        );

        var execution = trigger(job);

        Instant now =
                execution.getAvailableAt();

        assertTrue(
                lifecycleService.enqueue(
                        execution.getJobId(),
                        execution.getId(),
                        now
                )
        );

        var claim = lifecycleService.claim(
                execution.getJobId(),
                execution.getId(),
                now
        ).orElseThrow();

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                outcomeService.complete(
                        claim,

                        HandlerExecutionOutcome.failure(
                                failureCode,
                                "Controlled retry cancellation test"
                        ),

                        now
                )
        );

        if (scheduleRetry) {

            assertTrue(
                    lifecycleService.scheduleRetry(
                            claim.jobId(),
                            claim.id(),
                            now
                    )
            );
        }

        return reload(
                execution.getExecutionId()
        );
    }

    private org.springframework.test.web.servlet.ResultActions
    cancelRetryThroughRest(
            JobExecution execution,
            Long expectedVersion
    ) throws Exception {

        return mockMvc.perform(
                post(
                        "/api/executions/{id}/cancel",
                        execution.getExecutionId()
                )
                .header(
                        "Authorization",
                        "Bearer " + accessToken
                )
                .contentType(
                        MediaType.APPLICATION_JSON
                )
                .content(
                        """
                        {"expectedVersion": %d}
                        """.formatted(expectedVersion)
                )
        );
    }

    private void assertCancelledRetry(
            JobExecution before
    ) {

        var cancelled = reload(
                before.getExecutionId()
        );

        assertEquals(
                ExecutionStatus.CANCELLED,
                cancelled.getStatus()
        );

        assertEquals(
                before.getVersion() + 1,
                cancelled.getVersion()
        );

        assertEquals(
                before.getAttemptCount(),
                cancelled.getAttemptCount()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                cancelled.getExecutionEngine()
        );

        assertEquals(
                before.getAvailableAt(),
                cancelled.getAvailableAt()
        );

        assertEquals(
                before.getStartedAt(),
                cancelled.getStartedAt()
        );

        assertEquals(
                before.getErrorMessage(),
                cancelled.getErrorMessage()
        );

        assertNull(
                cancelled.getNextRetryAt()
        );

        assertNotNull(
                cancelled.getCompletedAt()
        );

        assertNotNull(
                cancelled.getCancellationRequestedAt()
        );

        assertEquals(
                cancelled.getCompletedAt(),
                cancelled.getCancellationRequestedAt()
        );

        Instant future = Instant.now()
                .plusSeconds(7200);

        assertFalse(
                lifecycleService.scheduleRetry(
                        cancelled.getJobId(),
                        cancelled.getId(),
                        future
                )
        );

        assertFalse(
                lifecycleService.requeueRetry(
                        cancelled.getJobId(),
                        cancelled.getId(),
                        future
                )
        );

        assertTrue(
                lifecycleService.claim(
                        cancelled.getJobId(),
                        cancelled.getId(),
                        future
                ).isEmpty()
        );

        assertEquals(
                cancelled.getVersion(),
                reload(
                        cancelled.getExecutionId()
                ).getVersion()
        );

        assertLatestEventMatchesExecution(
                cancelled
        );
    }

    @Test
    void shouldCancelRetryScheduledExecutionThroughRest()
            throws Exception {

        var scheduled = createRetryCancellationFixture(

                JobHandlerException.Code.TRANSIENT_FAILURE,

                true
        );

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                scheduled.getStatus()
        );

        assertNotNull(
                scheduled.getNextRetryAt()
        );

        cancelRetryThroughRest(
                scheduled,
                scheduled.getVersion()
        )
        .andExpect(status().isOk())
        .andExpect(
                jsonPath("$.status")
                        .value("CANCELLED")
        )
        .andExpect(
                jsonPath("$.attemptCount")
                        .value(1)
        );

        assertCancelledRetry(scheduled);

        UUID executionId =
                scheduled.getExecutionId();

        assertEvents(
                executionId,
                "EXECUTION_CREATED",
                "EXECUTION_QUEUED",
                "EXECUTION_STARTED",
                "EXECUTION_FAILED",
                "EXECUTION_RETRY_SCHEDULED",
                "EXECUTION_CANCELLED"
        );

        assertEquals(
                6L,
                countExecutionAudits(executionId)
        );

        var cancelled = reload(executionId);

        // A duplicate cancellation request with
        // the latest version must still be rejected.

        cancelRetryThroughRest(
                cancelled,
                cancelled.getVersion()
        )
        .andExpect(status().isConflict())
        .andExpect(
                jsonPath("$.errorCode")
                        .value(
                                "INVALID_EXECUTION_TRANSITION"
                        )
        );

        assertEquals(
                6,
                eventTypes(executionId).size()
        );

        assertEquals(
                6L,
                countExecutionAudits(executionId)
        );
    }

    @Test
    void shouldCancelPendingLocalFailuresBeforeRetryScheduling()
            throws Exception {

        for (var code : List.of(

                JobHandlerException.Code.TRANSIENT_FAILURE,

                JobHandlerException.Code.TIMED_OUT
        )) {

            var failed =
                    createRetryCancellationFixture(
                            code,
                            false
                    );

            ExecutionStatus expectedStatus =
                    code == JobHandlerException.Code.TIMED_OUT

                            ? ExecutionStatus.TIMED_OUT

                            : ExecutionStatus.FAILED;

            assertEquals(
                    expectedStatus,
                    failed.getStatus()
            );

            assertNull(
                    failed.getNextRetryAt()
            );

            cancelRetryThroughRest(
                    failed,
                    failed.getVersion()
            ).andExpect(status().isOk());

            assertCancelledRetry(failed);

            String failureEvent =
                    code == JobHandlerException.Code.TIMED_OUT

                            ? "EXECUTION_TIMED_OUT"

                            : "EXECUTION_FAILED";

            assertEvents(
                    failed.getExecutionId(),
                    "EXECUTION_CREATED",
                    "EXECUTION_QUEUED",
                    "EXECUTION_STARTED",
                    failureEvent,
                    "EXECUTION_CANCELLED"
            );

            assertEquals(
                    5L,

                    countExecutionAudits(
                            failed.getExecutionId()
                    )
            );
        }
    }

    @Test
    void shouldRejectStaleRetryCancellationVersion()
            throws Exception {

        var scheduled =
                createRetryCancellationFixture(
                        JobHandlerException.Code.TRANSIENT_FAILURE,
                        true
                );

        Instant retryAt =
                scheduled.getNextRetryAt();

        cancelRetryThroughRest(
                scheduled,
                scheduled.getVersion() - 1
        )
        .andExpect(status().isConflict())
        .andExpect(
                jsonPath("$.errorCode")
                        .value(
                                "EXECUTION_VERSION_CONFLICT"
                        )
        );

        var unchanged = reload(
                scheduled.getExecutionId()
        );

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                unchanged.getStatus()
        );

        assertEquals(
                retryAt,
                unchanged.getNextRetryAt()
        );

        assertEquals(
                scheduled.getVersion(),
                unchanged.getVersion()
        );

        assertNull(
                unchanged.getCancellationRequestedAt()
        );

        assertNull(
                unchanged.getCompletedAt()
        );

        assertEquals(
                5,

                eventTypes(
                        scheduled.getExecutionId()
                ).size()
        );

        assertEquals(
                5L,

                countExecutionAudits(
                        scheduled.getExecutionId()
                )
        );

        cancelRetryThroughRest(
                unchanged,
                unchanged.getVersion()
        ).andExpect(status().isOk());

        assertCancelledRetry(unchanged);
    }

    @Test
    void shouldAllowRetryCancellationWhileParentJobIsPaused()
            throws Exception {

        var scheduled =
                createRetryCancellationFixture(
                        JobHandlerException.Code.TIMED_OUT,
                        true
                );

        var job = jobRepository.findById(
                scheduled.getJobId()
        ).orElseThrow();

        job.setStatus(JobStatus.PAUSED);

        jobRepository.saveAndFlush(job);

        cancelRetryThroughRest(
                scheduled,
                scheduled.getVersion()
        ).andExpect(status().isOk());

        assertCancelledRetry(scheduled);

        job = jobRepository.findById(
                scheduled.getJobId()
        ).orElseThrow();

        job.setStatus(JobStatus.ACTIVE);

        jobRepository.saveAndFlush(job);

        // Resuming a job must not revive its
        // previously cancelled execution.

        assertFalse(
                lifecycleService.requeueRetry(
                        scheduled.getJobId(),
                        scheduled.getId(),
                        Instant.now().plusSeconds(7200)
                )
        );

        assertEquals(
                ExecutionStatus.CANCELLED,

                reload(
                        scheduled.getExecutionId()
                ).getStatus()
        );

        assertEvents(
                scheduled.getExecutionId(),
                "EXECUTION_CREATED",
                "EXECUTION_QUEUED",
                "EXECUTION_STARTED",
                "EXECUTION_TIMED_OUT",
                "EXECUTION_RETRY_SCHEDULED",
                "EXECUTION_CANCELLED"
        );
    }



    private boolean advanceRetryTransition(
            JobExecution execution,
            boolean requeue,
            Instant referenceTime
    ) {

        return requeue

                ? lifecycleService.requeueRetry(
                        execution.getJobId(),
                        execution.getId(),
                        referenceTime,
                        execution.getVersion()
                )

                : lifecycleService.scheduleRetry(
                        execution.getJobId(),
                        execution.getId(),
                        referenceTime,
                        execution.getVersion()
                );
    }

    private Instant retryTransitionTime(
            JobExecution execution,
            boolean requeue
    ) {

        return requeue

                ? execution.getNextRetryAt()

                : execution.getStartedAt()
                           .plusSeconds(1);
    }

    private String retryTransitionEvent(
            boolean requeue
    ) {

        return requeue

                ? "EXECUTION_QUEUED"

                : "EXECUTION_RETRY_SCHEDULED";
    }

    private void assertRetryStateUnchanged(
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
                before.getQueuedAt(),
                after.getQueuedAt()
        );

        assertEquals(
                before.getStartedAt(),
                after.getStartedAt()
        );

        assertEquals(
                before.getCompletedAt(),
                after.getCompletedAt()
        );

        assertEquals(
                before.getCancellationRequestedAt(),
                after.getCancellationRequestedAt()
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

    private void verifyCancellationRace(
            boolean requeue
    ) throws Exception {

        var before = createRetryCancellationFixture(
                JobHandlerException.Code.TRANSIENT_FAILURE,
                requeue
        );

        UUID executionId =
                before.getExecutionId();

        Instant referenceTime =
                retryTransitionTime(
                        before,
                        requeue
                );

        List<String> previousEvents =
                eventTypes(executionId);

        long previousAudits =
                countExecutionAudits(executionId);

        CountDownLatch ready =
                new CountDownLatch(2);

        CountDownLatch start =
                new CountDownLatch(1);

        ExecutorService pool =
                Executors.newFixedThreadPool(2);

        try {

            Future<Integer> cancellation =
                    pool.submit(() -> {

                        ready.countDown();

                        assertTrue(
                                start.await(
                                        10,
                                        TimeUnit.SECONDS
                                )
                        );

                        return cancelRetryThroughRest(
                                before,
                                before.getVersion()
                        )
                        .andReturn()
                        .getResponse()
                        .getStatus();
                    });

            Future<Boolean> retry =
                    pool.submit(() -> {

                        ready.countDown();

                        assertTrue(
                                start.await(
                                        10,
                                        TimeUnit.SECONDS
                                )
                        );

                        return advanceRetryTransition(
                                before,
                                requeue,
                                referenceTime
                        );
                    });

            assertTrue(
                    ready.await(
                            10,
                            TimeUnit.SECONDS
                    )
            );

            start.countDown();

            int cancellationStatus =
                    cancellation.get(
                            30,
                            TimeUnit.SECONDS
                    );

            boolean retryAccepted =
                    retry.get(
                            30,
                            TimeUnit.SECONDS
                    );

            var persisted =
                    reload(executionId);

            assertEquals(
                    before.getVersion() + 1,
                    persisted.getVersion()
            );

            assertEquals(
                    before.getAttemptCount(),
                    persisted.getAttemptCount()
            );

            assertEquals(
                    ExecutionEngine.LOCAL,
                    persisted.getExecutionEngine()
            );

            assertEquals(
                    previousAudits + 1,
                    countExecutionAudits(executionId)
            );

            var expectedEvents =
                    new java.util.ArrayList<>(
                            previousEvents
                    );

            if (cancellationStatus == 200) {

                // Cancellation won the race.

                assertFalse(retryAccepted);

                assertCancelledRetry(before);

                expectedEvents.add(
                        "EXECUTION_CANCELLED"
                );

                assertEquals(
                        expectedEvents,
                        eventTypes(executionId)
                );

            } else {

                // Retry transition won the race.
                // Cancellation must reject its
                // stale expected version.

                assertEquals(
                        409,
                        cancellationStatus
                );

                assertTrue(retryAccepted);

                assertEquals(
                        requeue

                                ? ExecutionStatus.QUEUED

                                : ExecutionStatus.RETRY_SCHEDULED,

                        persisted.getStatus()
                );

                expectedEvents.add(
                        retryTransitionEvent(requeue)
                );

                assertEquals(
                        expectedEvents,
                        eventTypes(executionId)
                );

                // Cancellation using the latest
                // version must remain possible.

                cancelRetryThroughRest(
                        persisted,
                        persisted.getVersion()
                ).andExpect(status().isOk());

                assertCancelledRetry(persisted);

                expectedEvents.add(
                        "EXECUTION_CANCELLED"
                );

                assertEquals(
                        expectedEvents,
                        eventTypes(executionId)
                );

                assertEquals(
                        previousAudits + 2,
                        countExecutionAudits(executionId)
                );
            }

            var cancelled =
                    reload(executionId);

            assertEquals(
                    ExecutionStatus.CANCELLED,
                    cancelled.getStatus()
            );

            assertNull(
                    cancelled.getNextRetryAt()
            );

            assertEquals(
                    1,
                    cancelled.getAttemptCount()
            );

            assertEquals(
                    1L,

                    eventTypes(executionId)
                            .stream()
                            .filter(
                                    "EXECUTION_CANCELLED"::equals
                            )
                            .count()
            );

            Instant future =
                    Instant.now().plusSeconds(7200);

            assertFalse(
                    lifecycleService.scheduleRetry(
                            cancelled.getJobId(),
                            cancelled.getId(),
                            future
                    )
            );

            assertFalse(
                    lifecycleService.requeueRetry(
                            cancelled.getJobId(),
                            cancelled.getId(),
                            future
                    )
            );

            assertTrue(
                    lifecycleService.claim(
                            cancelled.getJobId(),
                            cancelled.getId(),
                            future
                    ).isEmpty()
            );

            assertRetryStateUnchanged(
                    cancelled,
                    reload(executionId)
            );

        } finally {

            start.countDown();

            pool.shutdownNow();

            assertTrue(
                    pool.awaitTermination(
                            30,
                            TimeUnit.SECONDS
                    )
            );
        }
    }

    @Test
    void shouldProtectCancellationAgainstConcurrentRetryScheduling()
            throws Exception {

        verifyCancellationRace(false);
    }

    @Test
    void shouldProtectCancellationAgainstConcurrentRetryRequeue()
            throws Exception {

        verifyCancellationRace(true);
    }

    private void verifyRetryOutboxFailure(
            boolean requeue
    ) throws Exception {

        var before = createRetryCancellationFixture(
                JobHandlerException.Code.TRANSIENT_FAILURE,
                requeue
        );

        UUID executionId =
                before.getExecutionId();

        Instant referenceTime =
                retryTransitionTime(
                        before,
                        requeue
                );

        EventType transitionEvent =
                EventType.valueOf(
                        retryTransitionEvent(requeue)
                );

        List<String> previousEvents =
                eventTypes(executionId);

        long previousAudits =
                countExecutionAudits(executionId);

        AtomicReference<EventEnvelope> captured =
                new AtomicReference<>();

        doAnswer(invocation -> {

            EventEnvelope event =
                    (EventEnvelope)
                            invocation.callRealMethod();

            captured.set(event);

            // Confirm that the outbox write
            // exists within the transaction.

            assertTrue(
                    outboxRepository
                            .findByEventId(
                                    event.eventId()
                            )
                            .isPresent()
            );

            assertEquals(
                    previousEvents.size() + 1,
                    eventTypes(executionId).size()
            );

            assertEquals(
                    previousAudits + 1,
                    countExecutionAudits(executionId)
            );

            throw new IllegalStateException(
                    "Controlled retry outbox failure"
            );

        }).when(lifecycleEvents).appendExecution(
                eq(transitionEvent),
                any(JobExecution.class),
                any(Instant.class)
        );

        try {

            var failure = assertThrows(
                    IllegalStateException.class,

                    () -> advanceRetryTransition(
                            before,
                            requeue,
                            referenceTime
                    )
            );

            assertEquals(
                    "Controlled retry outbox failure",
                    failure.getMessage()
            );

            assertNotNull(
                    captured.get()
            );

            var persisted =
                    reload(executionId);

            assertRetryStateUnchanged(
                    before,
                    persisted
            );

            assertEquals(
                    previousEvents,
                    eventTypes(executionId)
            );

            assertEquals(
                    previousAudits,
                    countExecutionAudits(executionId)
            );

            assertTrue(
                    outboxRepository.findByEventId(
                            captured.get().eventId()
                    ).isEmpty()
            );

        } finally {

            // Restore real event persistence
            // before retrying the operation.

            doCallRealMethod()
                    .when(lifecycleEvents)
                    .appendExecution(
                            eq(transitionEvent),
                            any(JobExecution.class),
                            any(Instant.class)
                    );
        }

        assertTrue(
                advanceRetryTransition(
                        before,
                        requeue,
                        referenceTime
                )
        );

        var recovered =
                reload(executionId);

        assertEquals(
                requeue

                        ? ExecutionStatus.QUEUED

                        : ExecutionStatus.RETRY_SCHEDULED,

                recovered.getStatus()
        );

        assertEquals(
                before.getVersion() + 1,
                recovered.getVersion()
        );

        assertEquals(
                before.getAttemptCount(),
                recovered.getAttemptCount()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                recovered.getExecutionEngine()
        );

        var expectedEvents =
                new java.util.ArrayList<>(
                        previousEvents
                );

        expectedEvents.add(
                transitionEvent.name()
        );

        assertEquals(
                expectedEvents,
                eventTypes(executionId)
        );

        assertEquals(
                previousAudits + 1,
                countExecutionAudits(executionId)
        );

        assertLatestEventMatchesExecution(
                recovered
        );

        // Reusing the previous version must
        // not duplicate the recovered transition.

        assertFalse(
                advanceRetryTransition(
                        before,
                        requeue,
                        referenceTime
                )
        );

        assertRetryStateUnchanged(
                recovered,
                reload(executionId)
        );
    }

    @Test
    void shouldRollbackRetrySchedulingAfterOutboxFailure()
            throws Exception {

        verifyRetryOutboxFailure(false);
    }

    @Test
    void shouldRollbackRetryRequeueAfterOutboxFailure()
            throws Exception {

        verifyRetryOutboxFailure(true);
    }


    private JobExecution requestRunningCancellation(
            JobExecution execution,
            long expectedVersion
    ) throws Exception {

        mockMvc.perform(
                post(
                        "/api/executions/{id}/cancel",
                        execution.getExecutionId()
                )
                .header(
                        "Authorization",
                        "Bearer " + accessToken
                )
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                        """
                        {"expectedVersion": %d}
                        """.formatted(expectedVersion)
                )
        )
                .andExpect(status().isOk())
                .andExpect(
                        jsonPath("$.status")
                                .value("CANCEL_REQUESTED")
                )
                .andExpect(
                        jsonPath("$.version")
                                .value(expectedVersion + 1)
                );

        return reload(
                execution.getExecutionId()
        );
    }

    private void assertRunningCancellationOutcome(
            HandlerExecutionOutcome reported
    ) throws Exception {

        Job job = createStoredJob(
                JobStatus.ACTIVE
        );

        JobExecution execution =
                trigger(job);

        UUID executionId =
                execution.getExecutionId();

        var claim = enqueueAndClaim(execution);

        JobExecution running =
                reload(executionId);

        long originalVersion =
                running.getVersion();

        Instant originalStartedAt =
                running.getStartedAt();

        assertEquals(
                TriggerType.MANUAL,
                running.getTriggerType()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                running.getExecutionEngine()
        );

        JobExecution requested =
                requestRunningCancellation(
                        running,
                        originalVersion
                );

        assertEquals(
                ExecutionStatus.CANCEL_REQUESTED,
                requested.getStatus()
        );

        assertEquals(
                originalVersion + 1,
                requested.getVersion()
        );

        assertEquals(
                originalStartedAt,
                requested.getStartedAt()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                requested.getExecutionEngine()
        );

        assertEquals(
                1,
                requested.getAttemptCount()
        );

        assertNotNull(
                requested.getCancellationRequestedAt()
        );

        assertNull(
                requested.getCompletedAt()
        );

        assertNull(
                requested.getNextRetryAt()
        );

        assertEvents(
                executionId,
                "EXECUTION_CREATED",
                "EXECUTION_QUEUED",
                "EXECUTION_STARTED",
                "EXECUTION_CANCEL_REQUESTED"
        );

        assertLatestEventMatchesExecution(
                requested
        );

        Instant finishedAt =
                requested.getCancellationRequestedAt()
                        .plusSeconds(1);

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                outcomeService.complete(
                        claim,
                        reported,
                        finishedAt
                )
        );

        JobExecution cancelled =
                reload(executionId);

        assertEquals(
                ExecutionStatus.CANCELLED,
                cancelled.getStatus()
        );

        assertEquals(
                originalVersion + 2,
                cancelled.getVersion()
        );

        assertEquals(
                finishedAt,
                cancelled.getCompletedAt()
        );

        assertEquals(
                requested.getCancellationRequestedAt(),
                cancelled.getCancellationRequestedAt()
        );

        assertEquals(
                originalStartedAt,
                cancelled.getStartedAt()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                cancelled.getExecutionEngine()
        );

        assertEquals(
                1,
                cancelled.getAttemptCount()
        );

        assertNull(
                cancelled.getNextRetryAt()
        );

        assertNull(
                cancelled.getResultPayload()
        );

        assertEquals(
                "CANCELLED: Execution cancelled",
                cancelled.getErrorMessage()
        );

        assertEvents(
                executionId,
                "EXECUTION_CREATED",
                "EXECUTION_QUEUED",
                "EXECUTION_STARTED",
                "EXECUTION_CANCEL_REQUESTED",
                "EXECUTION_CANCELLED"
        );

        assertLatestEventMatchesExecution(
                cancelled
        );

        assertEquals(
                5L,
                countExecutionAudits(executionId)
        );

        /*
         * Replaying the original execution result
         * must not create another terminal event.
         */
        assertEquals(
                ExecutionOutcomeService.Result
                        .STALE_OR_MISSING,

                outcomeService.complete(
                        claim,
                        reported,
                        finishedAt
                )
        );

        assertEquals(
                5,
                eventTypes(executionId).size()
        );

        assertEquals(
                5L,
                countExecutionAudits(executionId)
        );
    }

    @Test
    void shouldOverrideSuccessfulManualResultAfterCancellationRequest()
            throws Exception {

        assertRunningCancellationOutcome(
                success()
        );
    }

    @Test
    void shouldOverrideManualTimeoutAfterCancellationRequest()
            throws Exception {

        assertRunningCancellationOutcome(
                HandlerExecutionOutcome.failure(
                        JobHandlerException.Code.TIMED_OUT,
                        "Execution deadline exceeded"
                )
        );
    }

    @Test
    void shouldRejectDuplicateRunningCancellationRequests()
            throws Exception {

        Job job = createStoredJob(
                JobStatus.ACTIVE
        );

        JobExecution execution =
                trigger(job);

        UUID executionId =
                execution.getExecutionId();

        var claim = enqueueAndClaim(execution);

        JobExecution running =
                reload(executionId);

        long originalVersion =
                running.getVersion();

        JobExecution requested =
                requestRunningCancellation(
                        running,
                        originalVersion
                );

        for (long version : new long[] {
                originalVersion,
                originalVersion + 1
        }) {

            String expectedCode =
                    version == originalVersion

                            ? "EXECUTION_VERSION_CONFLICT"

                            : "INVALID_EXECUTION_TRANSITION";

            mockMvc.perform(
                    post(
                            "/api/executions/{id}/cancel",
                            executionId
                    )
                    .header(
                            "Authorization",
                            "Bearer " + accessToken
                    )
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(
                            """
                            {"expectedVersion": %d}
                            """.formatted(version)
                    )
            )
                    .andExpect(status().isConflict())
                    .andExpect(
                            jsonPath("$.errorCode")
                                    .value(expectedCode)
                    );
        }

        JobExecution unchanged =
                reload(executionId);

        assertEquals(
                ExecutionStatus.CANCEL_REQUESTED,
                unchanged.getStatus()
        );

        assertEquals(
                originalVersion + 1,
                unchanged.getVersion()
        );

        assertEquals(
                requested.getCancellationRequestedAt(),
                unchanged.getCancellationRequestedAt()
        );

        assertNull(
                unchanged.getCompletedAt()
        );

        assertEquals(
                4,
                eventTypes(executionId).size()
        );

        assertEquals(
                4L,
                countExecutionAudits(executionId)
        );

        assertEquals(
                ExecutionOutcomeService.Result.APPLIED,

                outcomeService.complete(
                        claim,
                        success(),
                        unchanged.getCancellationRequestedAt()
                                .plusSeconds(1)
                )
        );

        assertEquals(
                ExecutionStatus.CANCELLED,
                reload(executionId).getStatus()
        );

        assertEquals(
                5,
                eventTypes(executionId).size()
        );

        assertEquals(
                5L,
                countExecutionAudits(executionId)
        );
    }


    @Test
    void shouldDeliverDurableCancellationToLocalControl()
            throws Exception {

        Job job = createStoredJob(
                JobStatus.ACTIVE
        );

        JobExecution execution = trigger(job);

        var claim = enqueueAndClaim(execution);

        JobExecution running = reload(
                execution.getExecutionId()
        );

        var control =
                new com.taskmesh.common.execution
                        .ExecutionControl(
                            java.time.Duration.ofSeconds(30)
                        );

        try (
                var registration =
                        localCancellationMonitor.track(
                                claim,
                                control
                        )
        ) {

            assertFalse(
                    control.isCancellationRequested()
            );

            JobExecution requested =
                    requestRunningCancellation(
                            running,
                            running.getVersion()
                    );

            long deadline = System.nanoTime()
                    + java.util.concurrent.TimeUnit
                            .SECONDS.toNanos(5);

            while (
                    !control.isCancellationRequested()

                    && System.nanoTime() < deadline
            ) {

                Thread.sleep(25);
            }

            assertTrue(
                    control.isCancellationRequested(),
                    "Durable cancellation was not delivered"
            );

            assertEquals(
                    ExecutionStatus.CANCEL_REQUESTED,
                    reload(
                            execution.getExecutionId()
                    ).getStatus()
            );

            var outcome =
                    HandlerExecutionOutcome.failure(
                            JobHandlerException.Code.CANCELLED,
                            "Execution cancellation requested"
                    );

            assertEquals(
                    ExecutionOutcomeService.Result.APPLIED,

                    outcomeService.complete(
                            claim,
                            outcome,
                            requested
                                    .getCancellationRequestedAt()
                                    .plusSeconds(1)
                    )
            );
        }

        JobExecution cancelled = reload(
                execution.getExecutionId()
        );

        assertEquals(
                ExecutionStatus.CANCELLED,
                cancelled.getStatus()
        );

        assertNull(cancelled.getNextRetryAt());

        assertNull(cancelled.getResultPayload());

        assertEvents(
                execution.getExecutionId(),

                "EXECUTION_CREATED",

                "EXECUTION_QUEUED",

                "EXECUTION_STARTED",

                "EXECUTION_CANCEL_REQUESTED",

                "EXECUTION_CANCELLED"
        );
    }

}
