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
}
