package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.execution.DistributedExecutionEnqueueScheduler;
import com.taskmesh.backend.execution.ExecutionQueueService;

import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class DistributedExecutionEnqueueIntegrationTest
        extends SchedulerRegressionSupport {

    @Autowired
    private ExecutionQueueService queueService;

    @Autowired
    private PlatformTransactionManager transactionManager;


    private DistributedExecutionEnqueueScheduler scheduler(
            int batchSize
    ) {

        return new DistributedExecutionEnqueueScheduler(
                queueService,
                jdbcTemplate,
                batchSize
        );
    }


    private Instant databaseNow() {

        return jdbcTemplate.queryForObject(
                "SELECT clock_timestamp()",
                OffsetDateTime.class
        ).toInstant();
    }


    private JobExecution createExecution(
            JobStatus parentStatus,
            Instant availableAt
    ) {

        var job = createStoredJob(parentStatus);

        JobExecution execution = new JobExecution();

        execution.setJobId(job.getId());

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

        execution.setScheduledAt(availableAt);

        execution.setAvailableAt(availableAt);

        return executionRepository.saveAndFlush(
                execution
        );
    }


    private JobExecution reload(JobExecution execution) {

        return executionRepository
                .findById(execution.getId())
                .orElseThrow();
    }


    private long queueEventCount(JobExecution execution) {

        return jdbcTemplate.queryForObject(

                """
                SELECT COUNT(*)
                FROM outbox_events
                WHERE aggregate_type = 'EXECUTION'
                  AND aggregate_id = ?
                  AND event_type = 'EXECUTION_QUEUED'
                """,

                Long.class,

                execution.getExecutionId().toString()
        );
    }


    private long queueAuditCount(JobExecution execution) {

        return jdbcTemplate.queryForObject(

                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND action = 'EXECUTION_QUEUED'
                """,

                Long.class,

                execution.getExecutionId().toString()
        );
    }


    @Test
    void shouldEnqueueDueExecutionWithoutClaimingIt() {

        var original = createExecution(
                JobStatus.ACTIVE,
                databaseNow().minusSeconds(60)
        );

        var scheduler = scheduler(25);

        var result = scheduler.runOnce();

        assertTrue(result.enqueued() >= 1);

        assertEquals(0, result.failed());

        var queued = reload(original);

        assertEquals(
                ExecutionStatus.QUEUED,
                queued.getStatus()
        );

        assertEquals(
                original.getVersion() + 1,
                queued.getVersion()
        );

        assertEquals(0, queued.getAttemptCount());

        assertNull(queued.getExecutionEngine());

        assertNull(queued.getStartedAt());

        assertNotNull(queued.getQueuedAt());

        assertFalse(
                queued.getQueuedAt()
                        .isBefore(queued.getAvailableAt())
        );

        assertEquals(1L, queueEventCount(original));

        assertEquals(1L, queueAuditCount(original));

        // Repeated scheduler cycles must be idempotent.

        scheduler.runOnce();

        var repeated = reload(original);

        assertEquals(
                queued.getVersion(),
                repeated.getVersion()
        );

        assertEquals(
                queued.getQueuedAt(),
                repeated.getQueuedAt()
        );

        assertEquals(1L, queueEventCount(original));

        assertEquals(1L, queueAuditCount(original));
    }


    @Test
    void shouldExcludeFutureAndInactiveExecutions() {

        Instant now = databaseNow();

        var future = createExecution(
                JobStatus.ACTIVE,
                now.plusSeconds(3600)
        );

        var paused = createExecution(
                JobStatus.PAUSED,
                now.minusSeconds(60)
        );

        var draft = createExecution(
                JobStatus.DRAFT,
                now.minusSeconds(60)
        );

        var archived = createExecution(
                JobStatus.ARCHIVED,
                now.minusSeconds(60)
        );

        scheduler(25).runOnce();

        for (var original : List.of(
                future,
                paused,
                draft,
                archived
        )) {

            var persisted = reload(original);

            assertEquals(
                    ExecutionStatus.SCHEDULED,
                    persisted.getStatus()
            );

            assertEquals(
                    original.getVersion(),
                    persisted.getVersion()
            );

            assertNull(persisted.getQueuedAt());

            assertNull(persisted.getExecutionEngine());

            assertEquals(0, persisted.getAttemptCount());

            assertEquals(0L, queueEventCount(original));

            assertEquals(0L, queueAuditCount(original));
        }
    }


    @Test
    void shouldProcessScheduledExecutionsInBoundedBatches() {

        Instant dueAt =
                databaseNow().minusSeconds(60);

        var executions = List.of(

                createExecution(
                        JobStatus.ACTIVE,
                        dueAt
                ),

                createExecution(
                        JobStatus.ACTIVE,
                        dueAt.plusSeconds(1)
                ),

                createExecution(
                        JobStatus.ACTIVE,
                        dueAt.plusSeconds(2)
                )
        );

        var scheduler = scheduler(1);

        for (int cycle = 1; cycle <= 3; cycle++) {

            var result = scheduler.runOnce();

            assertEquals(1, result.discovered());

            assertEquals(1, result.enqueued());

            assertEquals(0, result.failed());

            long queued = executions.stream()

                    .map(this::reload)

                    .filter(execution ->
                            execution.getStatus()
                                    == ExecutionStatus.QUEUED)

                    .count();

            assertEquals(cycle, queued);
        }

        for (var execution : executions) {

            assertEquals(1L, queueEventCount(execution));

            assertEquals(1L, queueAuditCount(execution));

            assertEquals(
                    0,
                    reload(execution).getAttemptCount()
            );
        }
    }


    @Test
    void shouldRejectEnclosingTransactionWithoutMutation() {

        var original = createExecution(
                JobStatus.ACTIVE,
                databaseNow().minusSeconds(60)
        );

        var scheduler = scheduler(25);

        new TransactionTemplate(
                transactionManager

        ).executeWithoutResult(transaction -> {

            assertThrows(

                    IllegalStateException.class,

                    scheduler::runOnce
            );

            transaction.setRollbackOnly();
        });

        assertEquals(

                ExecutionStatus.SCHEDULED,

                reload(original).getStatus()
        );

        assertEquals(0L, queueEventCount(original));

        assertEquals(0L, queueAuditCount(original));
    }
}
