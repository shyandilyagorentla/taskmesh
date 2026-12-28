package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.execution.*;

import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class LocalExecutionProcessorIntegrationTest
        extends SchedulerRegressionSupport {

    @Autowired
    private LocalExecutionProcessor processor;

    private JobExecution createExecution(
            JobStatus jobStatus,
            JobType jobType,
            Map<String, Object> payload,
            int timeoutSeconds,
            int maxRetries
    ) {

        var job = createStoredJob(jobStatus);

        job.setJobType(jobType);
        job.setPayload(payload);
        job.setTimeoutSeconds(timeoutSeconds);
        job.setMaxRetries(maxRetries);

        job = jobRepository.saveAndFlush(job);

        JobExecution execution = new JobExecution();

        execution.setJobId(job.getId());
        execution.setTriggeredBy(actor.getId());
        execution.setTriggerType(TriggerType.MANUAL);

        execution.setJobType(jobType);
        execution.setPriority(JobPriority.NORMAL);
        execution.setPayload(payload);

        execution.setTimeoutSeconds(timeoutSeconds);
        execution.setMaxRetries(maxRetries);
        execution.setRetryDelaySeconds(15);

        Instant dueAt = Instant.now()
                .minusSeconds(1)
                .truncatedTo(ChronoUnit.MICROS);

        execution.setScheduledAt(dueAt);
        execution.setAvailableAt(dueAt);

        return executionRepository.saveAndFlush(
                execution
        );
    }

    private JobExecution reload(JobExecution execution) {

        return executionRepository
                .findById(execution.getId())
                .orElseThrow();
    }

    private void process() {

        assertEquals(
                LocalExecutionProcessor.Result.APPLIED,
                processor.processNext(25)
        );
    }

    @Test
    void shouldExecuteAndPersistAllSixHandlerTypes() {

        Map<JobType, Map<String, Object>> payloads =
                Map.of(
                        JobType.SIMULATION,
                        Map.of("durationMs", 10),

                        JobType.DATA_PROCESSING,
                        Map.of(
                                "operation", "SUM",
                                "values", List.of(10, 20, 30)
                        ),

                        JobType.REPORT_GENERATION,
                        Map.of(
                                "values", List.of(1, 2, 3)
                        ),

                        JobType.CHECKSUM,
                        Map.of("input", "TaskMesh"),

                        JobType.BATCH_PROCESSING,
                        Map.of(
                                "operation", "UPPERCASE",
                                "items", List.of("TaskMesh")
                        ),

                        JobType.HEALTH_CHECK,
                        Map.of("check", "ALL")
                );

        for (JobType type : JobType.values()) {

            JobExecution execution = createExecution(
                    JobStatus.ACTIVE,
                    type,
                    payloads.get(type),
                    30,
                    2
            );

            process();

            JobExecution persisted =
                    reload(execution);

            assertEquals(
                    ExecutionStatus.SUCCEEDED,
                    persisted.getStatus()
            );

            assertEquals(
                    1,
                    persisted.getAttemptCount()
            );

            assertNotNull(persisted.getQueuedAt());
            assertNotNull(persisted.getStartedAt());
            assertNotNull(persisted.getCompletedAt());

            assertNull(persisted.getErrorMessage());

            Map<?, ?> result =
                    (Map<?, ?>) persisted.getResultPayload();

            assertEquals(
                    type.name(),
                    result.get("handler")
            );

            Long auditCount =
                    jdbcTemplate.queryForObject(
                            """
                            SELECT COUNT(*)
                            FROM audit_logs
                            WHERE resource_type = 'EXECUTION'
                              AND resource_id = ?
                              AND actor_type = 'SYSTEM'
                              AND action IN (
                                  'EXECUTION_QUEUED',
                                  'EXECUTION_STARTED',
                                  'EXECUTION_SUCCEEDED'
                              )
                            """,
                            Long.class,
                            execution.getExecutionId().toString()
                    );

            assertEquals(3L, auditCount);
        }

        assertEquals(
                LocalExecutionProcessor.Result.IDLE,
                processor.processNext(25)
        );
    }

    @Test
    void shouldPersistActualTransientAndPermanentHandlerFailures() {

        JobExecution transientFailure = createExecution(
                JobStatus.ACTIVE,
                JobType.SIMULATION,
                Map.of(
                        "durationMs", 0,
                        "failureMode", "TRANSIENT"
                ),
                30,
                2
        );

        process();

        var failed = reload(transientFailure);

        assertEquals(
                ExecutionStatus.FAILED,
                failed.getStatus()
        );

        assertNull(failed.getCompletedAt());

        assertTrue(
                failed.getErrorMessage()
                        .startsWith("TRANSIENT_FAILURE:")
        );

        JobExecution permanentFailure = createExecution(
                JobStatus.ACTIVE,
                JobType.SIMULATION,
                Map.of(
                        "durationMs", 0,
                        "failureMode", "PERMANENT"
                ),
                30,
                2
        );

        process();

        var deadLetter = reload(permanentFailure);

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                deadLetter.getStatus()
        );

        assertNotNull(deadLetter.getCompletedAt());

        assertEquals(
                1,
                deadLetter.getAttemptCount()
        );
    }

    @Test
    void shouldPersistTimeoutFromActualHandlerExecution() {

        JobExecution execution = createExecution(
                JobStatus.ACTIVE,
                JobType.SIMULATION,
                Map.of("durationMs", 3000),
                1,
                2
        );

        process();

        JobExecution persisted = reload(execution);

        assertEquals(
                ExecutionStatus.TIMED_OUT,
                persisted.getStatus()
        );

        assertEquals(1, persisted.getAttemptCount());

        assertNull(persisted.getResultPayload());
        assertNull(persisted.getCompletedAt());

        assertTrue(
                persisted.getErrorMessage()
                        .startsWith("TIMED_OUT:")
        );
    }

    @Test
    void shouldPreserveExecutionsForInactiveParentJobs() {

        for (JobStatus status : List.of(
                JobStatus.DRAFT,
                JobStatus.PAUSED,
                JobStatus.ARCHIVED
        )) {

            JobExecution execution = createExecution(
                    status,
                    JobType.SIMULATION,
                    Map.of("durationMs", 0),
                    30,
                    2
            );

            assertEquals(
                    LocalExecutionProcessor.Result.IDLE,
                    processor.processNext(25)
            );

            var persisted = reload(execution);

            assertEquals(
                    ExecutionStatus.SCHEDULED,
                    persisted.getStatus()
            );

            assertEquals(
                    0,
                    persisted.getAttemptCount()
            );

            assertNull(persisted.getResultPayload());
        }
    }

    @Test
    void shouldContinueFixedDelayAfterActualSuccessfulExecution() {

        var job = createStoredJob(JobStatus.ACTIVE);

        job.setJobType(JobType.SIMULATION);
        job.setPayload(Map.of("durationMs", 0));

        job = jobRepository.saveAndFlush(job);

        var schedule = createSchedule(
                job,
                ScheduleType.FIXED_DELAY
        );

        Instant dueAt = Instant.now()
                .minusSeconds(1)
                .truncatedTo(ChronoUnit.MICROS);

        schedule.setStartAt(dueAt);
        schedule.setNextRunAt(dueAt);

        schedule = scheduleRepository
                .saveAndFlush(schedule);

        assertEquals(
                com.taskmesh.backend.schedule
                        .ScheduledExecutionGenerator.Result.CREATED,

                generator.generate(
                        job.getId(),
                        schedule.getId(),
                        Instant.now()
                )
        );

        process();

        var execution = executionRepository
                .findByScheduleIdAndScheduledAt(
                        schedule.getId(),
                        dueAt
                )
                .orElseThrow();

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                execution.getStatus()
        );

        assertEquals(
                1,
                completionPolling.poll(10).continued()
        );

        var continued =
                reloadSchedule(schedule.getId());

        assertEquals(
                execution.getCompletedAt()
                        .plusSeconds(60),

                continued.getNextRunAt()
        );

        assertEquals(
                ScheduleStatus.ACTIVE,
                continued.getStatus()
        );

        assertEquals(
                1L,
                continued.getTotalRuns()
        );
    }


    @Test
    void shouldAutomaticallyRetryUntilBudgetIsExhausted() {

        JobExecution execution = createExecution(
                JobStatus.ACTIVE,
                JobType.SIMULATION,
                Map.of(
                        "durationMs", 0,
                        "failureMode", "TRANSIENT"
                ),
                30,
                1
        );

        // Long delay ensures that a normal polling
        // tick cannot accidentally execute the retry.
        execution.setRetryDelaySeconds(3600);

        executionRepository.saveAndFlush(
                execution
        );

        // Attempt 1 fails through the real handler.
        process();

        var failed = reload(execution);

        assertEquals(
                ExecutionStatus.FAILED,
                failed.getStatus()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                failed.getExecutionEngine()
        );

        assertEquals(
                1,
                failed.getAttemptCount()
        );

        assertNull(
                failed.getNextRetryAt()
        );

        // The next polling tick schedules the retry.
        assertEquals(
                LocalExecutionProcessor.Result.IDLE,
                processor.processNext(25)
        );

        var scheduled = reload(execution);

        assertEquals(
                ExecutionStatus.RETRY_SCHEDULED,
                scheduled.getStatus()
        );

        assertNotNull(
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

        // An additional tick must not reschedule
        // or execute the retry prematurely.
        assertEquals(
                LocalExecutionProcessor.Result.IDLE,
                processor.processNext(25)
        );

        var unchanged = reload(execution);

        assertEquals(
                scheduled.getVersion(),
                unchanged.getVersion()
        );

        assertEquals(
                scheduled.getNextRetryAt(),
                unchanged.getNextRetryAt()
        );

        // Controlled test fixture: make the persisted
        // retry due without sleeping.
        assertEquals(
                1,
                jdbcTemplate.update(
                        """
                        UPDATE job_executions

                        SET next_retry_at = started_at,

                            available_at = started_at,

                            version = version + 1

                        WHERE id = ?

                          AND status = 'RETRY_SCHEDULED'
                        """,

                        execution.getId()
                )
        );

        // The processor discovers and requeues the
        // retry, claims attempt 2 and runs the handler.
        process();

        var exhausted = reload(execution);

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                exhausted.getStatus()
        );

        assertEquals(
                2,
                exhausted.getAttemptCount()
        );

        assertNotNull(
                exhausted.getCompletedAt()
        );

        assertNull(
                exhausted.getNextRetryAt()
        );

        assertEquals(
                LocalExecutionProcessor.Result.IDLE,
                processor.processNext(25)
        );

        assertEquals(
                2,
                reload(execution).getAttemptCount()
        );

        var retryLogs = persistedLogs(execution);

        assertEquals(4, retryLogs.size());

        assertEquals(
                List.of("1", "1", "2", "2"),
                retryLogs.stream()
                        .map(row -> row.get("attempt_number"))
                        .toList()
        );

        assertEquals(
                List.of(
                        "ATTEMPT_STARTED",
                        "ATTEMPT_OUTCOME_COMMITTED",
                        "ATTEMPT_STARTED",
                        "ATTEMPT_OUTCOME_COMMITTED"
                ),
                retryLogs.stream()
                        .map(row -> row.get("event"))
                        .toList()
        );

        for (var entry : retryLogs) {

            assertEquals(
                    execution.getExecutionId(),
                    entry.get("correlation_id")
            );
        }

        assertEquals(
                4L,
                retryLogs.stream()
                        .map(row -> row.get("log_id"))
                        .distinct()
                        .count()
        );

        Map<String, Long> expectedEvents = Map.of(

                "EXECUTION_QUEUED", 2L,

                "EXECUTION_STARTED", 2L,

                "EXECUTION_FAILED", 1L,

                "EXECUTION_RETRY_SCHEDULED", 1L,

                "EXECUTION_DEAD_LETTERED", 1L
        );

        for (var event : expectedEvents.entrySet()) {

            Long count = jdbcTemplate.queryForObject(
                    """
                    SELECT COUNT(*)

                    FROM outbox_events

                    WHERE aggregate_type = 'EXECUTION'

                      AND aggregate_id = ?

                      AND event_type = ?
                    """,

                    Long.class,

                    execution.getExecutionId().toString(),

                    event.getKey()
            );

            assertEquals(
                    event.getValue(),
                    count,
                    event.getKey()
            );
        }
    }


    private List<Map<String, Object>> persistedLogs(
            JobExecution execution
    ) {

        return jdbcTemplate.queryForList(
                """
                SELECT log_id,
                       correlation_id,
                       attempt_id,
                       log_level,
                       source,
                       message,
                       context::text AS context_json,
                       context->>'event' AS event,
                       context->>'engine' AS engine,
                       context->>'attemptNumber' AS attempt_number,
                       context->>'handlerOutcome' AS handler_outcome,
                       context->>'errorCode' AS error_code
                FROM execution_logs
                WHERE execution_id = ?
                ORDER BY logged_at, id
                """,
                execution.getId()
        );
    }

    private void assertLogPair(
            JobExecution execution,
            String outcomeLevel,
            String handlerOutcome
    ) {

        var entries = persistedLogs(execution);

        assertEquals(2, entries.size());

        assertEquals(
                "ATTEMPT_STARTED",
                entries.get(0).get("event")
        );

        assertEquals(
                "ATTEMPT_OUTCOME_COMMITTED",
                entries.get(1).get("event")
        );

        assertEquals("INFO", entries.get(0).get("log_level"));

        assertEquals(outcomeLevel, entries.get(1).get("log_level"));

        assertEquals(
                handlerOutcome,
                entries.get(1).get("handler_outcome")
        );

        assertNotEquals(
                entries.get(0).get("log_id"),
                entries.get(1).get("log_id")
        );

        for (var entry : entries) {

            assertEquals(
                    execution.getExecutionId(),
                    entry.get("correlation_id")
            );

            assertNull(entry.get("attempt_id"));

            assertEquals("LOCAL", entry.get("engine"));

            assertEquals("1", entry.get("attempt_number"));

            assertEquals(
                    "backend.local-executor",
                    entry.get("source")
            );
        }
    }

    @Test
    void shouldPersistCorrelatedLocalLogsWithoutRawHandlerPayload() {

        var execution = createExecution(
                JobStatus.ACTIVE,
                JobType.CHECKSUM,
                Map.of("input", "private-log-fixture-value"),
                30,
                2
        );

        process();

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                reload(execution).getStatus()
        );

        assertLogPair(execution, "INFO", "SUCCEEDED");

        for (var entry : persistedLogs(execution)) {

            assertFalse(
                    entry.toString().contains(
                            "private-log-fixture-value"
                    )
            );
        }

        assertEquals(
                LocalExecutionProcessor.Result.IDLE,
                processor.processNext(25)
        );

        assertEquals(2, persistedLogs(execution).size());
    }

    @Test
    void shouldPersistFailureAndTimeoutDiagnostics() {

        var failed = createExecution(
                JobStatus.ACTIVE,
                JobType.SIMULATION,
                Map.of(
                        "durationMs", 0,
                        "failureMode", "PERMANENT"
                ),
                30,
                2
        );

        process();

        assertEquals(
                ExecutionStatus.DEAD_LETTER,
                reload(failed).getStatus()
        );

        assertLogPair(failed, "ERROR", "FAILED");

        assertEquals(
                "PERMANENT_FAILURE",
                persistedLogs(failed).get(1).get("error_code")
        );

        var timedOut = createExecution(
                JobStatus.ACTIVE,
                JobType.SIMULATION,
                Map.of("durationMs", 3000),
                1,
                2
        );

        process();

        assertEquals(
                ExecutionStatus.TIMED_OUT,
                reload(timedOut).getStatus()
        );

        assertLogPair(timedOut, "WARN", "TIMED_OUT");

        assertEquals(
                "TIMED_OUT",
                persistedLogs(timedOut).get(1).get("error_code")
        );
    }

    @Test
    void shouldNotCreateLogsForUnclaimedInactiveExecution() {

        var execution = createExecution(
                JobStatus.PAUSED,
                JobType.SIMULATION,
                Map.of("durationMs", 0),
                30,
                2
        );

        assertEquals(
                LocalExecutionProcessor.Result.IDLE,
                processor.processNext(25)
        );

        assertEquals(
                ExecutionStatus.SCHEDULED,
                reload(execution).getStatus()
        );

        assertTrue(persistedLogs(execution).isEmpty());
    }

    @Test
    void shouldCommitSuccessfulExecutionDespiteDatabaseLogRejection() {

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        var execution = createExecution(
                JobStatus.ACTIVE,
                JobType.SIMULATION,
                Map.of("durationMs", 0),
                30,
                2
        );

        /*
         * Temporary test-only constraint affecting
         * this exact execution. Existing rows are
         * not modified.
         */
        jdbcTemplate.execute(
                """
                ALTER TABLE execution_logs
                ADD CONSTRAINT test_local_log_rejection
                CHECK (execution_id <> %d)
                NOT VALID
                """.formatted(execution.getId())
        );

        try {

            process();

            var stored = reload(execution);

            assertEquals(
                    ExecutionStatus.SUCCEEDED,
                    stored.getStatus()
            );

            assertEquals(1, stored.getAttemptCount());

            assertTrue(
                    persistedLogs(execution).isEmpty()
            );

            assertEquals(
                    LocalExecutionProcessor.Result.IDLE,
                    processor.processNext(25)
            );

            assertEquals(
                    1,
                    reload(execution).getAttemptCount()
            );

        } finally {

            jdbcTemplate.execute(
                    """
                    ALTER TABLE execution_logs
                    DROP CONSTRAINT test_local_log_rejection
                    """
            );
        }
    }
}
