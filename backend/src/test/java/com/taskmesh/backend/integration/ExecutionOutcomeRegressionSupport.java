package com.taskmesh.backend.integration;

import com.taskmesh.common.execution.HandlerExecutionOutcome;

import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.execution.*;

import com.taskmesh.common.domain.*;

import org.springframework.beans.factory.annotation.Autowired;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

abstract class ExecutionOutcomeRegressionSupport
        extends SchedulerRegressionSupport {

    @Autowired
    protected ExecutionLifecycleService lifecycleService;

    @Autowired
    protected ExecutionOutcomeService outcomeService;

    protected ExecutionLifecycleService.ClaimedExecution
    createClaim(int maxRetries) {

        Job job = createStoredJob(
                JobStatus.ACTIVE
        );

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
        execution.setMaxRetries(maxRetries);
        execution.setRetryDelaySeconds(15);

        execution.setScheduledAt(START);
        execution.setAvailableAt(START);

        execution = executionRepository
                .saveAndFlush(execution);

        assertTrue(
                lifecycleService.enqueue(
                        job.getId(),
                        execution.getId(),
                        START
                )
        );

        return lifecycleService.claim(
                job.getId(),
                execution.getId(),
                START
        ).orElseThrow();
    }

    protected JobExecution reload(
            ExecutionLifecycleService.ClaimedExecution claim
    ) {

        return executionRepository
                .findById(claim.id())
                .orElseThrow();
    }

    protected ExecutionOutcomeService.Result complete(
            ExecutionLifecycleService.ClaimedExecution claim,
            HandlerExecutionOutcome outcome
    ) {

        return outcomeService.complete(
                claim,
                outcome,
                START.plusSeconds(5)
        );
    }

    protected long auditCount(
            ExecutionLifecycleService.ClaimedExecution claim,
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
                """,
                Long.class,
                claim.executionId().toString(),
                action
        );
    }
}
