package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.repository.AuditLogRepository;
import com.taskmesh.common.domain.JobStatus;

import jakarta.servlet.ServletException;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import org.springframework.test.web.servlet.ResultActions;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.any;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
class JobTransactionIntegrationTest
        extends JobRegressionSupport {

    @MockitoBean
    private AuditLogRepository auditRepository;

    @FunctionalInterface
    interface RequestOperation {

        ResultActions execute() throws Exception;
    }

    private void simulateAuditFailure() {

        when(auditRepository.save(any(AuditLog.class)))
                .thenThrow(
                        new IllegalStateException(
                                "Simulated job audit failure"
                        )
                );
    }

    private void expectAuditFailure(
            RequestOperation operation
    ) throws Exception {

        try {

            operation.execute()
                    .andExpect(status().is5xxServerError());

        } catch (ServletException exception) {

            Throwable cause = exception;

            boolean found = false;

            while (cause != null) {

                if ("Simulated job audit failure"
                        .equals(cause.getMessage())) {

                    found = true;

                    break;
                }

                cause = cause.getCause();
            }

            assertTrue(
                    found,
                    "Expected simulated audit failure"
            );
        }

        verify(auditRepository)
                .save(any(AuditLog.class));
    }

    @Test
    void shouldRollbackJobCreationWhenAuditFails()
            throws Exception {

        simulateAuditFailure();

        expectAuditFailure(
                () -> create("Rollback Creation Job")
        );

        Long count = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM jobs
                WHERE created_by = ?
                """,
                Long.class,
                actor.getId()
        );

        assertEquals(0L, count);
    }

    @Test
    void shouldRollbackJobUpdateWhenAuditFails()
            throws Exception {

        Job job = createStoredJob(JobStatus.DRAFT);

        long version = job.getVersion();

        simulateAuditFailure();

        expectAuditFailure(
                () -> update(
                        job.getId(),
                        version,
                        "Rollback Update Job"
                )
        );

        Job persisted = jobRepository
                .findById(job.getId())
                .orElseThrow();

        assertEquals(
                "Regression Job",
                persisted.getName()
        );

        assertEquals(
                version,
                persisted.getVersion()
        );
    }

    @Test
    void shouldRollbackJobActivationWhenAuditFails()
            throws Exception {

        Job job = createStoredJob(JobStatus.DRAFT);

        long version = job.getVersion();

        simulateAuditFailure();

        expectAuditFailure(
                () -> activate(
                        job.getId(),
                        version
                )
        );

        Job persisted = jobRepository
                .findById(job.getId())
                .orElseThrow();

        assertEquals(
                JobStatus.DRAFT,
                persisted.getStatus()
        );

        assertEquals(
                version,
                persisted.getVersion()
        );
    }
}
