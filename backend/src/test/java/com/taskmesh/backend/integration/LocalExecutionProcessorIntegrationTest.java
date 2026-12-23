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
}
