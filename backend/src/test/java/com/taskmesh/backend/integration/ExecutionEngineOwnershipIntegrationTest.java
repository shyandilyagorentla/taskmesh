package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.Test;

import com.taskmesh.backend.execution.ExecutionLifecycleService;
import com.taskmesh.backend.execution.ExecutionQueueService;

import org.springframework.beans.factory.annotation.Autowired;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.test.context.ActiveProfiles;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class ExecutionEngineOwnershipIntegrationTest
        extends SchedulerRegressionSupport {

    @Autowired
    private ExecutionLifecycleService lifecycleService;

    @Autowired
    private ExecutionQueueService queueService;

    private JobExecution createExecution() {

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

        execution.setMaxRetries(2);

        execution.setRetryDelaySeconds(15);

        execution.setScheduledAt(START);

        execution.setAvailableAt(START);

        return executionRepository.saveAndFlush(
                execution
        );
    }

    private JobExecution reload(Long id) {

        return executionRepository
                .findById(id)
                .orElseThrow();
    }

    private String storedEngine(Long id) {

        return jdbcTemplate.queryForObject(
                """
                SELECT execution_engine
                FROM job_executions
                WHERE id = ?
                """,

                String.class,

                id
        );
    }

    @Test
    void shouldLeaveNewExecutionUnassigned() {

        var execution = createExecution();

        assertNull(
                reload(execution.getId())
                        .getExecutionEngine()
        );

        assertNull(
                storedEngine(execution.getId())
        );

        assertEquals(
                0,
                execution.getAttemptCount()
        );
    }

    @Test
    void shouldPersistLocalEngineOwnership() {

        var execution = createExecution();

        execution.setExecutionEngine(
                ExecutionEngine.LOCAL
        );

        executionRepository.saveAndFlush(
                execution
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                reload(execution.getId())
                        .getExecutionEngine()
        );

        assertEquals(
                "LOCAL",
                storedEngine(execution.getId())
        );
    }

    @Test
    void shouldPersistDistributedEngineOwnership() {

        var execution = createExecution();

        execution.setExecutionEngine(
                ExecutionEngine.DISTRIBUTED
        );

        executionRepository.saveAndFlush(
                execution
        );

        assertEquals(
                ExecutionEngine.DISTRIBUTED,
                reload(execution.getId())
                        .getExecutionEngine()
        );

        assertEquals(
                "DISTRIBUTED",
                storedEngine(execution.getId())
        );
    }

    @Test
    void shouldRejectInvalidEngineOwnership() {

        var execution = createExecution();

        assertThrows(
                DataIntegrityViolationException.class,

                () -> jdbcTemplate.update(
                        """
                        UPDATE job_executions

                        SET execution_engine = ?

                        WHERE id = ?
                        """,

                        "UNKNOWN",

                        execution.getId()
                )
        );

        assertNull(
                storedEngine(execution.getId())
        );

        assertNull(
                reload(execution.getId())
                        .getExecutionEngine()
        );
    }


    @Test
    void shouldBindLocalOwnershipOnSuccessfulClaim() {

        var execution = createExecution();

        assertTrue(
                lifecycleService.enqueue(
                        execution.getJobId(),
                        execution.getId(),
                        START
                )
        );

        // Initial enqueue remains engine-neutral.
        assertNull(
                storedEngine(execution.getId())
        );

        var claim = lifecycleService.claim(
                execution.getJobId(),
                execution.getId(),
                START
        ).orElseThrow();

        var persisted = reload(
                execution.getId()
        );

        assertEquals(
                ExecutionEngine.LOCAL,
                persisted.getExecutionEngine()
        );

        assertEquals(
                "LOCAL",
                storedEngine(execution.getId())
        );

        assertEquals(
                ExecutionStatus.RUNNING,
                persisted.getStatus()
        );

        assertEquals(
                1,
                persisted.getAttemptCount()
        );

        assertEquals(
                persisted.getVersion(),
                claim.version()
        );
    }

    @Test
    void shouldRejectLocalClaimOfDistributedExecution() {

        var execution = createExecution();

        execution.setExecutionEngine(
                ExecutionEngine.DISTRIBUTED
        );

        executionRepository.saveAndFlush(
                execution
        );

        assertTrue(
                lifecycleService.enqueue(
                        execution.getJobId(),
                        execution.getId(),
                        START
                )
        );

        var before = reload(execution.getId());

        assertTrue(
                lifecycleService.claim(
                        execution.getJobId(),
                        execution.getId(),
                        START
                ).isEmpty()
        );

        var after = reload(execution.getId());

        assertEquals(
                ExecutionStatus.QUEUED,
                after.getStatus()
        );

        assertEquals(
                0,
                after.getAttemptCount()
        );

        assertEquals(
                before.getVersion(),
                after.getVersion()
        );

        assertEquals(
                "DISTRIBUTED",
                storedEngine(execution.getId())
        );
    }

    @Test
    void shouldExcludeDistributedExecutionsFromLocalQueue() {

        var distributed = createExecution();

        distributed.setExecutionEngine(
                ExecutionEngine.DISTRIBUTED
        );

        distributed.setPriority(
                JobPriority.CRITICAL
        );

        executionRepository.saveAndFlush(
                distributed
        );

        assertTrue(
                lifecycleService.enqueue(
                        distributed.getJobId(),
                        distributed.getId(),
                        START
                )
        );

        var local = createExecution();

        assertTrue(
                lifecycleService.enqueue(
                        local.getJobId(),
                        local.getId(),
                        START
                )
        );

        // A search limit of one must not be consumed
        // by the higher-priority distributed execution.

        var claim = queueService.claimNext(
                START,
                1
        ).orElseThrow();

        assertEquals(
                local.getExecutionId(),
                claim.executionId()
        );

        assertEquals(
                ExecutionStatus.QUEUED,
                reload(distributed.getId())
                        .getStatus()
        );

        assertEquals(
                "LOCAL",
                storedEngine(local.getId())
        );
    }

    @Test
    void shouldRejectUnresolvedHistoricalOwnership() {

        var execution = createExecution();

        assertTrue(
                lifecycleService.enqueue(
                        execution.getJobId(),
                        execution.getId(),
                        START
                )
        );

        var queued = reload(execution.getId());

        queued.setAttemptCount(1);

        executionRepository.saveAndFlush(
                queued
        );

        assertNull(
                storedEngine(queued.getId())
        );

        assertTrue(
                lifecycleService.claim(
                        queued.getJobId(),
                        queued.getId(),
                        START
                ).isEmpty()
        );

        assertTrue(
                queueService.claimNext(
                        START,
                        10
                ).isEmpty()
        );

        assertEquals(
                1,
                reload(queued.getId())
                        .getAttemptCount()
        );
    }

    @Test
    void shouldRejectChangingEstablishedEngineOwnership() {

        var execution = createExecution();

        execution.setExecutionEngine(
                ExecutionEngine.LOCAL
        );

        executionRepository.saveAndFlush(
                execution
        );

        assertThrows(
                DataIntegrityViolationException.class,

                () -> jdbcTemplate.update(
                        """
                        UPDATE job_executions

                        SET execution_engine =
                            'DISTRIBUTED'

                        WHERE id = ?
                        """,

                        execution.getId()
                )
        );

        assertEquals(
                "LOCAL",
                storedEngine(execution.getId())
        );
    }

    @Test
    void shouldRejectRemovingEstablishedEngineOwnership() {

        var execution = createExecution();

        execution.setExecutionEngine(
                ExecutionEngine.DISTRIBUTED
        );

        executionRepository.saveAndFlush(
                execution
        );

        assertThrows(
                DataIntegrityViolationException.class,

                () -> jdbcTemplate.update(
                        """
                        UPDATE job_executions

                        SET execution_engine = NULL

                        WHERE id = ?
                        """,

                        execution.getId()
                )
        );

        assertEquals(
                "DISTRIBUTED",
                storedEngine(execution.getId())
        );
    }

}
