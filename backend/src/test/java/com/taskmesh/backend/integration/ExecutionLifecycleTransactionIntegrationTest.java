package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.execution.ExecutionLifecycleService;
import com.taskmesh.backend.repository.AuditLogRepository;

import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.any;

@SpringBootTest
@ActiveProfiles("test")
class ExecutionLifecycleTransactionIntegrationTest
        extends SchedulerRegressionSupport {

    @Autowired
    private ExecutionLifecycleService lifecycleService;

    @MockitoBean
    private AuditLogRepository auditRepository;

    private JobExecution createExecution() {

        var job = createStoredJob(JobStatus.ACTIVE);

        JobExecution execution = new JobExecution();

        execution.setJobId(job.getId());
        execution.setTriggeredBy(actor.getId());
        execution.setTriggerType(TriggerType.MANUAL);
        execution.setJobType(JobType.SIMULATION);
        execution.setPriority(JobPriority.NORMAL);

        execution.setPayload(Map.of("durationMs", 500));

        execution.setTimeoutSeconds(120);
        execution.setMaxRetries(2);
        execution.setRetryDelaySeconds(15);

        execution.setScheduledAt(START);
        execution.setAvailableAt(START);

        return executionRepository.saveAndFlush(execution);
    }

    private JobExecution reload(JobExecution execution) {

        return executionRepository
                .findById(execution.getId())
                .orElseThrow();
    }

    private void simulateAuditFailure() {

        when(auditRepository.save(any(AuditLog.class)))
                .thenThrow(
                        new IllegalStateException(
                                "Simulated execution audit failure"
                        )
                );
    }

    @Test
    void shouldRollbackEnqueueWhenAuditFails() {

        JobExecution execution = createExecution();

        simulateAuditFailure();

        assertThrows(
                IllegalStateException.class,
                () -> lifecycleService.enqueue(
                        execution.getJobId(),
                        execution.getId(),
                        START
                )
        );

        JobExecution persisted = reload(execution);

        assertEquals(
                ExecutionStatus.SCHEDULED,
                persisted.getStatus()
        );

        assertNull(persisted.getQueuedAt());

        assertEquals(
                execution.getVersion(),
                persisted.getVersion()
        );

        verify(auditRepository)
                .save(any(AuditLog.class));
    }

    @Test
    void shouldRollbackClaimWhenAuditFails() {

        JobExecution execution = createExecution();

        assertTrue(
                lifecycleService.enqueue(
                        execution.getJobId(),
                        execution.getId(),
                        START
                )
        );

        JobExecution before = reload(execution);

        simulateAuditFailure();

        assertThrows(
                IllegalStateException.class,
                () -> lifecycleService.claim(
                        execution.getJobId(),
                        execution.getId(),
                        START
                )
        );

        JobExecution persisted = reload(execution);

        assertEquals(
                ExecutionStatus.QUEUED,
                persisted.getStatus()
        );

        assertEquals(0, persisted.getAttemptCount());

        assertNull(persisted.getStartedAt());

        assertEquals(
                before.getVersion(),
                persisted.getVersion()
        );

        verify(auditRepository, times(2))
                .save(any(AuditLog.class));
    }
}
