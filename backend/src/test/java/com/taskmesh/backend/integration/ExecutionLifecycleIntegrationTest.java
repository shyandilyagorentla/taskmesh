package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.execution.ExecutionLifecycleService;
import com.taskmesh.backend.execution.ExecutionQueueService;

import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class ExecutionLifecycleIntegrationTest
        extends SchedulerRegressionSupport {

    @Autowired
    private ExecutionLifecycleService lifecycleService;

    @Autowired
    private ExecutionQueueService queueService;

    private JobExecution createExecution(
            Job job,
            JobPriority priority,
            Instant availableAt
    ) {

        JobExecution execution = new JobExecution();

        execution.setJobId(job.getId());
        execution.setTriggeredBy(actor.getId());
        execution.setTriggerType(TriggerType.MANUAL);

        execution.setJobType(JobType.SIMULATION);
        execution.setPriority(priority);
        execution.setPayload(Map.of("durationMs", 500));

        execution.setTimeoutSeconds(120);
        execution.setMaxRetries(2);
        execution.setRetryDelaySeconds(15);

        execution.setScheduledAt(availableAt);
        execution.setAvailableAt(availableAt);

        return executionRepository.saveAndFlush(execution);
    }

    private JobExecution reload(JobExecution execution) {

        return executionRepository
                .findById(execution.getId())
                .orElseThrow();
    }

    private boolean enqueue(JobExecution execution) {

        return lifecycleService.enqueue(
                execution.getJobId(),
                execution.getId(),
                START
        );
    }

    private long audits(
            JobExecution execution,
            String action
    ) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND actor_type = 'SYSTEM'
                  AND action = ?
                  AND outcome = 'SUCCESS'
                """,
                Long.class,
                execution.getExecutionId().toString(),
                action
        );
    }

    @Test
    void shouldEnqueueDueExecutionAndPersistAudit() {

        Job job = createStoredJob(JobStatus.ACTIVE);

        JobExecution execution = createExecution(
                job, JobPriority.NORMAL, START
        );

        var result = queueService.enqueueDue(START, 10);

        assertEquals(1, result.discovered());
        assertEquals(1, result.enqueued());
        assertEquals(0, result.failed());

        JobExecution persisted = reload(execution);

        assertEquals(
                ExecutionStatus.QUEUED,
                persisted.getStatus()
        );

        assertEquals(START, persisted.getQueuedAt());
        assertNull(persisted.getStartedAt());
        assertEquals(0, persisted.getAttemptCount());

        assertEquals(
                execution.getVersion() + 1,
                persisted.getVersion()
        );

        assertEquals(
                1L,
                audits(execution, "EXECUTION_QUEUED")
        );

        assertFalse(enqueue(execution));

        assertEquals(
                1L,
                audits(execution, "EXECUTION_QUEUED")
        );
    }

    @Test
    void shouldIgnoreFutureExecutions() {

        Job job = createStoredJob(JobStatus.ACTIVE);

        JobExecution execution = createExecution(
                job,
                JobPriority.CRITICAL,
                START.plusSeconds(60)
        );

        assertEquals(
                0,
                queueService.enqueueDue(START, 10)
                        .discovered()
        );

        assertFalse(enqueue(execution));

        assertEquals(
                ExecutionStatus.SCHEDULED,
                reload(execution).getStatus()
        );
    }

    @Test
    void shouldIgnoreExecutionsForInactiveParentJobs() {

        for (JobStatus status : new JobStatus[]{
                JobStatus.DRAFT,
                JobStatus.PAUSED,
                JobStatus.ARCHIVED
        }) {

            Job job = createStoredJob(status);

            JobExecution execution = createExecution(
                    job,
                    JobPriority.CRITICAL,
                    START
            );

            assertFalse(enqueue(execution));

            assertTrue(
                    lifecycleService.claim(
                            job.getId(),
                            execution.getId(),
                            START
                    ).isEmpty()
            );

            assertEquals(
                    ExecutionStatus.SCHEDULED,
                    reload(execution).getStatus()
            );
        }

        assertEquals(
                0,
                queueService.enqueueDue(START, 10)
                        .discovered()
        );
    }

    @Test
    void shouldClaimQueuedExecutionAndIncrementAttemptCount() {

        Job job = createStoredJob(JobStatus.ACTIVE);

        JobExecution execution = createExecution(
                job, JobPriority.NORMAL, START
        );

        assertTrue(enqueue(execution));

        Instant claimTime = START.plusSeconds(1);

        var claimed = queueService
                .claimNext(claimTime, 10)
                .orElseThrow();

        assertEquals(
                execution.getExecutionId(),
                claimed.executionId()
        );

        assertEquals(1, claimed.attemptNumber());
        assertEquals(120, claimed.timeoutSeconds());
        assertEquals(500, claimed.payload().get("durationMs"));

        assertEquals(
                claimTime,
                claimed.startedAt()
        );

        JobExecution persisted = reload(execution);

        assertEquals(
                ExecutionStatus.RUNNING,
                persisted.getStatus()
        );

        assertEquals(1, persisted.getAttemptCount());
        assertEquals(claimTime, persisted.getStartedAt());

        assertEquals(
                1L,
                audits(execution, "EXECUTION_STARTED")
        );

        assertTrue(
                queueService.claimNext(claimTime, 10)
                        .isEmpty()
        );
    }

    @Test
    void shouldRespectPriorityAndDeterministicTieBreaking() {

        Job job = createStoredJob(JobStatus.ACTIVE);

        JobExecution low = createExecution(
                job, JobPriority.LOW, START
        );

        JobExecution firstHigh = createExecution(
                job, JobPriority.HIGH, START
        );

        JobExecution secondHigh = createExecution(
                job, JobPriority.HIGH, START
        );

        JobExecution critical = createExecution(
                job, JobPriority.CRITICAL, START
        );

        assertEquals(
                2,
                queueService.enqueueDue(START, 2)
                        .enqueued()
        );

        assertEquals(
                ExecutionStatus.QUEUED,
                reload(critical).getStatus()
        );

        assertEquals(
                ExecutionStatus.QUEUED,
                reload(firstHigh).getStatus()
        );

        assertEquals(
                ExecutionStatus.SCHEDULED,
                reload(low).getStatus()
        );

        assertEquals(
                2,
                queueService.enqueueDue(START, 10)
                        .enqueued()
        );

        for (JobExecution expected : List.of(
                critical,
                firstHigh,
                secondHigh,
                low
        )) {

            var claimed = queueService
                    .claimNext(START, 10)
                    .orElseThrow();

            assertEquals(
                    expected.getExecutionId(),
                    claimed.executionId()
            );
        }

        assertTrue(
                queueService.claimNext(START, 10)
                        .isEmpty()
        );
    }

    @Test
    void shouldPreventClaimAfterParentJobIsPaused() {

        Job job = createStoredJob(JobStatus.ACTIVE);

        JobExecution execution = createExecution(
                job, JobPriority.NORMAL, START
        );

        assertTrue(enqueue(execution));

        job.setStatus(JobStatus.PAUSED);

        jobRepository.saveAndFlush(job);

        assertTrue(
                queueService.claimNext(START, 10)
                        .isEmpty()
        );

        assertTrue(
                lifecycleService.claim(
                        job.getId(),
                        execution.getId(),
                        START
                ).isEmpty()
        );

        assertEquals(
                ExecutionStatus.QUEUED,
                reload(execution).getStatus()
        );
    }

    @Test
    void shouldNotClaimCancelledExecution() {

        Job job = createStoredJob(JobStatus.ACTIVE);

        JobExecution execution = createExecution(
                job, JobPriority.NORMAL, START
        );

        assertTrue(enqueue(execution));

        JobExecution persisted = reload(execution);

        persisted.transitionTo(
                ExecutionStatus.CANCELLED
        );

        persisted.setCompletedAt(START);

        executionRepository.saveAndFlush(persisted);

        assertTrue(
                lifecycleService.claim(
                        job.getId(),
                        execution.getId(),
                        START
                ).isEmpty()
        );

        assertEquals(
                ExecutionStatus.CANCELLED,
                reload(execution).getStatus()
        );

        assertEquals(
                0L,
                audits(execution, "EXECUTION_STARTED")
        );
    }

    @Test
    void shouldAllowOnlyOneConcurrentClaim()
            throws Exception {

        Job job = createStoredJob(JobStatus.ACTIVE);

        JobExecution execution = createExecution(
                job, JobPriority.NORMAL, START
        );

        assertTrue(enqueue(execution));

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        Callable<Boolean> claim = () -> {

            ready.countDown();

            assertTrue(
                    start.await(10, TimeUnit.SECONDS)
            );

            return lifecycleService.claim(
                    job.getId(),
                    execution.getId(),
                    START
            ).isPresent();
        };

        try {

            var first = executor.submit(claim);
            var second = executor.submit(claim);

            assertTrue(
                    ready.await(10, TimeUnit.SECONDS)
            );

            start.countDown();

            boolean firstResult =
                    first.get(30, TimeUnit.SECONDS);

            boolean secondResult =
                    second.get(30, TimeUnit.SECONDS);

            assertNotEquals(firstResult, secondResult);

        } finally {

            start.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            30, TimeUnit.SECONDS
                    )
            );
        }

        JobExecution persisted = reload(execution);

        assertEquals(
                ExecutionStatus.RUNNING,
                persisted.getStatus()
        );

        assertEquals(1, persisted.getAttemptCount());

        assertEquals(
                1L,
                audits(execution, "EXECUTION_STARTED")
        );
    }

    @Test
    void shouldEnforceAttemptBudgetAndBatchBoundaries() {

        Job job = createStoredJob(JobStatus.ACTIVE);

        JobExecution execution = createExecution(
                job, JobPriority.NORMAL, START
        );

        execution.setAttemptCount(
                execution.getMaxRetries() + 1
        );

        executionRepository.saveAndFlush(execution);

        assertFalse(enqueue(execution));

        assertEquals(
                0,
                queueService.enqueueDue(START, 10)
                        .discovered()
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> queueService.enqueueDue(START, 0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> queueService.enqueueDue(START, 101)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> queueService.claimNext(START, 0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> queueService.claimNext(START, 101)
        );
    }
}
