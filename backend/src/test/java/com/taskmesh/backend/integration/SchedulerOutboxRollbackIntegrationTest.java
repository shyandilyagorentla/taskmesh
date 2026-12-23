package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.backend.event.LifecycleEventService;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.event.EventEnvelope;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
class SchedulerOutboxRollbackIntegrationTest
        extends SchedulerRegressionSupport {

    @MockitoSpyBean
    private LifecycleEventService lifecycleEvents;

    @Test
    void shouldRollbackExecutionScheduleAuditAndBothEvents() {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.FIXED_RATE
        );

        Long scheduleId = schedule.getId();

        long originalVersion = schedule.getVersion();

        AtomicReference<EventEnvelope> captured =
                new AtomicReference<>();

        doAnswer(invocation -> {

            EventEnvelope event =
                    (EventEnvelope)
                            invocation.callRealMethod();

            captured.set(event);

            Long events = jdbcTemplate.queryForObject(
                    """
                    SELECT COUNT(*)
                    FROM outbox_events
                    WHERE payload ->> 'jobId' = ?
                    """,
                    Long.class,
                    job.getId().toString()
            );

            assertEquals(2L, events);

            throw new IllegalStateException(
                    "Controlled scheduler outbox failure"
            );

        }).when(lifecycleEvents).appendSchedule(
                eq(EventType.SCHEDULE_UPDATED),
                any(JobSchedule.class),
                any(Instant.class)
        );

        var failure = assertThrows(
                IllegalStateException.class,
                () -> generator.generate(
                        job.getId(),
                        scheduleId,
                        START
                )
        );

        assertEquals(
                "Controlled scheduler outbox failure",
                failure.getMessage()
        );

        assertNotNull(captured.get());

        var persisted = reloadSchedule(scheduleId);

        assertEquals(
                originalVersion,
                persisted.getVersion()
        );

        assertEquals(0L, persisted.getTotalRuns());

        assertNull(persisted.getLastRunAt());

        assertEquals(
                START,
                persisted.getNextRunAt()
        );

        assertEquals(
                ScheduleStatus.ACTIVE,
                persisted.getStatus()
        );

        assertTrue(
                executionRepository
                        .findByScheduleIdAndScheduledAt(
                                scheduleId,
                                START
                        )
                        .isEmpty()
        );

        Long events = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM outbox_events
                WHERE payload ->> 'jobId' = ?
                """,
                Long.class,
                job.getId().toString()
        );

        assertEquals(0L, events);

        Long audits = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'EXECUTION'
                  AND metadata ->> 'jobId' = ?
                """,
                Long.class,
                job.getId().toString()
        );

        assertEquals(0L, audits);
    }
}
