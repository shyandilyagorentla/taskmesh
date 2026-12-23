package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.event.LifecycleEventService;
import com.taskmesh.backend.repository.OutboxEventRepository;

import com.taskmesh.common.domain.EventType;
import com.taskmesh.common.event.EventEnvelope;

import jakarta.servlet.ServletException;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.ResultActions;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
class JobOutboxRollbackIntegrationTest
        extends JobRegressionSupport {

    @MockitoSpyBean
    private LifecycleEventService lifecycleEvents;

    @Autowired
    private OutboxEventRepository outboxRepository;

    private static final String CONTROLLED_FAILURE =
            "Controlled failure after outbox persistence";

    @FunctionalInterface
    interface RequestOperation {

        ResultActions perform() throws Exception;
    }

    private void expectRequestFailure(
            RequestOperation operation
    ) throws Exception {

        try {

            operation.perform()
                    .andExpect(status().is5xxServerError());

        } catch (ServletException exception) {

            Throwable cause = exception;

            while (cause.getCause() != null) {
                cause = cause.getCause();
            }

            assertInstanceOf(
                    IllegalStateException.class,
                    cause
            );

            assertEquals(
                    CONTROLLED_FAILURE,
                    cause.getMessage()
            );
        }
    }

    private AtomicReference<EventEnvelope> failAfterAppend(
            EventType eventType
    ) {

        AtomicReference<EventEnvelope> captured =
                new AtomicReference<>();

        doAnswer(invocation -> {

            EventEnvelope event =
                    (EventEnvelope)
                            invocation.callRealMethod();

            captured.set(event);

            assertTrue(
                    outboxRepository.findByEventId(
                            event.eventId()
                    ).isPresent()
            );

            throw new IllegalStateException(
                    CONTROLLED_FAILURE
            );

        }).when(lifecycleEvents).appendJob(
                eq(eventType),
                any(Job.class),
                any(Instant.class)
        );

        return captured;
    }

    @Test
    void shouldRollbackJobCreationAuditAndOutboxTogether()
            throws Exception {

        var captured = failAfterAppend(
                EventType.JOB_CREATED
        );

        expectRequestFailure(
                () -> create("Rollback Creation")
        );

        EventEnvelope event = captured.get();

        assertNotNull(event);

        Long jobs = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM jobs
                WHERE created_by = ?
                """,
                Long.class,
                actor.getId()
        );

        assertEquals(0L, jobs);

        Long audits = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_user_id = ?
                  AND resource_type = 'JOB'
                """,
                Long.class,
                actor.getId()
        );

        assertEquals(0L, audits);

        assertTrue(
                outboxRepository
                        .findByEventId(event.eventId())
                        .isEmpty()
        );
    }

    @Test
    void shouldRollbackJobUpdateAuditAndOutboxTogether()
            throws Exception {

        create("Original Job")
                .andExpect(status().isCreated());

        Long jobId = jdbcTemplate.queryForObject(
                """
                SELECT id
                FROM jobs
                WHERE created_by = ?
                """,
                Long.class,
                actor.getId()
        );

        Job original = jobRepository
                .findById(jobId)
                .orElseThrow();

        long originalVersion = original.getVersion();

        var captured = failAfterAppend(
                EventType.JOB_UPDATED
        );

        expectRequestFailure(
                () -> update(
                        jobId,
                        originalVersion,
                        "Uncommitted Job Name"
                )
        );

        EventEnvelope failedEvent = captured.get();

        assertNotNull(failedEvent);

        Job persisted = jobRepository
                .findById(jobId)
                .orElseThrow();

        assertEquals(
                "Original Job",
                persisted.getName()
        );

        assertEquals(
                originalVersion,
                persisted.getVersion()
        );

        assertEquals(1L, countAudits(jobId));

        assertTrue(
                outboxRepository
                        .findByEventId(
                                failedEvent.eventId()
                        )
                        .isEmpty()
        );

        Long events = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM outbox_events
                WHERE aggregate_type = 'JOB'
                  AND aggregate_id = ?
                """,
                Long.class,
                jobId.toString()
        );

        assertEquals(1L, events);
    }
}
