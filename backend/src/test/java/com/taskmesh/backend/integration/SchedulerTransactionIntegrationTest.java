package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.repository.AuditLogRepository;
import com.taskmesh.backend.schedule.ScheduledExecutionGenerator;
import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.any;

@SpringBootTest
@ActiveProfiles("test")
class SchedulerTransactionIntegrationTest
        extends SchedulerRegressionSupport {

    @MockitoBean
    private AuditLogRepository auditRepository;

    private void simulateAuditFailure() {

        when(auditRepository.save(any(AuditLog.class)))
                .thenThrow(
                        new IllegalStateException(
                                "Simulated scheduler audit failure"
                        )
                );
    }

    @Test
    void shouldRollbackExecutionAndScheduleWhenAuditFails() {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.ONE_TIME
        );

        long originalVersion = schedule.getVersion();

        simulateAuditFailure();

        IllegalStateException failure = assertThrows(
                IllegalStateException.class,
                () -> generate(schedule)
        );

        assertEquals(
                "Simulated scheduler audit failure",
                failure.getMessage()
        );

        assertEquals(
                0L,
                executionRepository.countByJobId(job.getId())
        );

        var persisted = reloadSchedule(schedule.getId());

        assertEquals(
                ScheduleStatus.ACTIVE,
                persisted.getStatus()
        );

        assertEquals(START, persisted.getNextRunAt());
        assertEquals(0L, persisted.getTotalRuns());
        assertNull(persisted.getLastRunAt());

        assertEquals(
                originalVersion,
                persisted.getVersion()
        );

        verify(auditRepository)
                .save(any(AuditLog.class));
    }

    @Test
    void shouldRollbackCompletionReconciliationWhenAuditFails() {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.FIXED_DELAY
        );

        assertEquals(
                ScheduledExecutionGenerator.Result.CREATED,
                generate(schedule)
        );

        finishExecution(
                schedule,
                START.plusSeconds(30)
        );

        var before = reloadSchedule(schedule.getId());

        simulateAuditFailure();

        IllegalStateException failure = assertThrows(
                IllegalStateException.class,
                () -> completionService.reconcile(
                        job.getId(),
                        schedule.getId()
                )
        );

        assertEquals(
                "Simulated scheduler audit failure",
                failure.getMessage()
        );

        var persisted = reloadSchedule(schedule.getId());

        assertEquals(
                ScheduleStatus.ACTIVE,
                persisted.getStatus()
        );

        assertNull(persisted.getNextRunAt());

        assertEquals(
                before.getVersion(),
                persisted.getVersion()
        );

        assertEquals(1L, persisted.getTotalRuns());

        assertEquals(
                1L,
                executionRepository.countByJobId(job.getId())
        );

        verify(auditRepository, times(2))
                .save(any(AuditLog.class));
    }
}
