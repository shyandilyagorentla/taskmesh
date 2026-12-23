package com.taskmesh.backend.integration;

import com.taskmesh.common.execution.HandlerExecutionOutcome;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.repository.AuditLogRepository;

import com.taskmesh.backend.execution.*;

import com.taskmesh.common.domain.ExecutionStatus;
import com.taskmesh.common.execution.JobHandlerResult;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.any;

@SpringBootTest
@ActiveProfiles("test")
class ExecutionOutcomeTransactionIntegrationTest
        extends ExecutionOutcomeRegressionSupport {

    @MockitoBean
    private AuditLogRepository auditRepository;

    @Test
    void shouldRollbackOutcomeWhenAuditPersistenceFails() {

        var claim = createClaim(2);

        when(auditRepository.save(any(AuditLog.class)))
                .thenThrow(
                        new IllegalStateException(
                                "Simulated outcome audit failure"
                        )
                );

        var outcome = HandlerExecutionOutcome.success(
                JobHandlerResult.success(
                        Map.of("processed", true)
                )
        );

        IllegalStateException failure = assertThrows(
                IllegalStateException.class,
                () -> complete(claim, outcome)
        );

        assertEquals(
                "Simulated outcome audit failure",
                failure.getMessage()
        );

        var persisted = reload(claim);

        assertEquals(
                ExecutionStatus.RUNNING,
                persisted.getStatus()
        );

        assertNull(persisted.getResultPayload());
        assertNull(persisted.getCompletedAt());

        assertEquals(
                claim.version(),
                persisted.getVersion()
        );

        assertEquals(
                1,
                persisted.getAttemptCount()
        );

        verify(auditRepository, times(3))
                .save(any(AuditLog.class));
    }
}
