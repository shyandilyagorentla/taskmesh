package com.taskmesh.backend.event;

import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.event.EventEnvelope;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static com.taskmesh.common.event.LifecycleEventPayloads.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class LifecycleEventServiceTest {

    private static final Instant NOW =
            Instant.parse("2030-01-01T10:00:00Z");

    private static final UUID EXECUTION_ID =
            UUID.fromString(
                    "7d58eb71-11e7-453c-8607-84906c84c948"
            );

    private OutboxEventWriter writer;

    private LifecycleEventService service;

    @BeforeEach
    void initialize() {

        writer = mock(OutboxEventWriter.class);

        service = new LifecycleEventService(writer);
    }

    private Job job() {

        Job job = mock(Job.class);

        when(job.getId()).thenReturn(42L);
        when(job.getVersion()).thenReturn(3L);
        when(job.getJobType()).thenReturn(JobType.SIMULATION);
        when(job.getStatus()).thenReturn(JobStatus.ACTIVE);
        when(job.getPriority()).thenReturn(JobPriority.HIGH);

        return job;
    }

    private JobSchedule schedule() {

        JobSchedule schedule =
                mock(JobSchedule.class);

        when(schedule.getId()).thenReturn(15L);
        when(schedule.getJobId()).thenReturn(42L);
        when(schedule.getVersion()).thenReturn(2L);

        when(schedule.getScheduleType())
                .thenReturn(ScheduleType.FIXED_DELAY);

        when(schedule.getStatus())
                .thenReturn(ScheduleStatus.ACTIVE);

        when(schedule.getTotalRuns()).thenReturn(1L);
        when(schedule.getMaxRuns()).thenReturn(5L);

        when(schedule.getNextRunAt())
                .thenReturn(NOW.plusSeconds(60));

        return schedule;
    }

    private JobExecution execution() {

        JobExecution execution =
                mock(JobExecution.class);

        when(execution.getId()).thenReturn(100L);

        when(execution.getExecutionId())
                .thenReturn(EXECUTION_ID);

        when(execution.getJobId()).thenReturn(42L);
        when(execution.getVersion()).thenReturn(3L);

        when(execution.getScheduleId())
                .thenReturn(null);

        when(execution.getJobType())
                .thenReturn(JobType.SIMULATION);

        when(execution.getPriority())
                .thenReturn(JobPriority.NORMAL);

        when(execution.getTriggerType())
                .thenReturn(TriggerType.MANUAL);

        when(execution.getStatus())
                .thenReturn(ExecutionStatus.SUCCEEDED);

        when(execution.getAttemptCount())
                .thenReturn(1);

        when(execution.getScheduledAt())
                .thenReturn(NOW);

        when(execution.getCompletedAt())
                .thenReturn(NOW.plusSeconds(1));

        return execution;
    }

    @Test
    void shouldMapPersistedJobAndReturnWrittenEvent() {

        JobLifecycle expected = new JobLifecycle(
                42L,
                JobType.SIMULATION,
                JobStatus.ACTIVE,
                JobPriority.HIGH,
                3L
        );

        EventEnvelope event = EventEnvelope.root(
                EventType.JOB_ACTIVATED,
                AggregateType.JOB,
                "42",
                NOW,
                "taskmesh-backend",
                expected.toPayload()
        );

        when(writer.append(
                EventType.JOB_ACTIVATED,
                expected,
                NOW
        )).thenReturn(event);

        assertSame(
                event,
                service.appendJob(
                        EventType.JOB_ACTIVATED,
                        job(),
                        NOW
                )
        );

        verify(writer).append(
                EventType.JOB_ACTIVATED,
                expected,
                NOW
        );

        verifyNoMoreInteractions(writer);
    }

    @Test
    void shouldMapPersistedScheduleStateAndVersion() {

        service.appendSchedule(
                EventType.SCHEDULE_RESUMED,
                schedule(),
                NOW
        );

        verify(writer).append(
                EventType.SCHEDULE_RESUMED,
                new ScheduleLifecycle(
                        15L,
                        42L,
                        ScheduleType.FIXED_DELAY,
                        ScheduleStatus.ACTIVE,
                        1L,
                        5L,
                        NOW.plusSeconds(60),
                        2L
                ),
                NOW
        );

        verifyNoMoreInteractions(writer);
    }

    @Test
    void shouldPreserveNullableScheduleFields() {

        JobSchedule schedule = schedule();

        when(schedule.getStatus())
                .thenReturn(ScheduleStatus.PAUSED);

        when(schedule.getMaxRuns())
                .thenReturn(null);

        when(schedule.getNextRunAt())
                .thenReturn(null);

        service.appendSchedule(
                EventType.SCHEDULE_PAUSED,
                schedule,
                NOW
        );

        verify(writer).append(
                EventType.SCHEDULE_PAUSED,
                new ScheduleLifecycle(
                        15L,
                        42L,
                        ScheduleType.FIXED_DELAY,
                        ScheduleStatus.PAUSED,
                        1L,
                        null,
                        null,
                        2L
                ),
                NOW
        );
    }

    @Test
    void shouldMapExecutionOutcomeWithoutRawResultData() {

        service.appendExecution(
                EventType.EXECUTION_SUCCEEDED,
                execution(),
                NOW.plusSeconds(1)
        );

        verify(writer).append(
                EventType.EXECUTION_SUCCEEDED,
                new ExecutionLifecycle(
                        EXECUTION_ID,
                        42L,
                        null,
                        JobType.SIMULATION,
                        JobPriority.NORMAL,
                        TriggerType.MANUAL,
                        ExecutionStatus.SUCCEEDED,
                        1,
                        NOW,
                        NOW.plusSeconds(1),
                        3L
                ),
                NOW.plusSeconds(1)
        );

        verifyNoMoreInteractions(writer);
    }

    @Test
    void shouldMapExecutionCancelledBeforeScheduledTime() {

        JobExecution execution = execution();

        when(execution.getScheduleId())
                .thenReturn(15L);

        when(execution.getTriggerType())
                .thenReturn(TriggerType.SCHEDULED);

        when(execution.getStatus())
                .thenReturn(ExecutionStatus.CANCELLED);

        when(execution.getAttemptCount())
                .thenReturn(0);

        when(execution.getScheduledAt())
                .thenReturn(NOW.plusSeconds(3600));

        when(execution.getCompletedAt())
                .thenReturn(NOW);

        service.appendExecution(
                EventType.EXECUTION_CANCELLED,
                execution,
                NOW
        );

        verify(writer).append(
                EventType.EXECUTION_CANCELLED,
                new ExecutionLifecycle(
                        EXECUTION_ID,
                        42L,
                        15L,
                        JobType.SIMULATION,
                        JobPriority.NORMAL,
                        TriggerType.SCHEDULED,
                        ExecutionStatus.CANCELLED,
                        0,
                        NOW.plusSeconds(3600),
                        NOW,
                        3L
                ),
                NOW
        );
    }

    @Test
    void shouldRejectUnpersistedEntitiesBeforeWriting() {

        Job job = job();

        when(job.getId()).thenReturn(null);

        assertThrows(
                IllegalArgumentException.class,
                () -> service.appendJob(
                        EventType.JOB_CREATED,
                        job,
                        NOW
                )
        );

        JobSchedule schedule = schedule();

        when(schedule.getVersion())
                .thenReturn(null);

        assertThrows(
                IllegalArgumentException.class,
                () -> service.appendSchedule(
                        EventType.SCHEDULE_RESUMED,
                        schedule,
                        NOW
                )
        );

        JobExecution execution = execution();

        when(execution.getVersion())
                .thenReturn(null);

        assertThrows(
                IllegalArgumentException.class,
                () -> service.appendExecution(
                        EventType.EXECUTION_SUCCEEDED,
                        execution,
                        NOW
                )
        );

        verifyNoInteractions(writer);
    }
}
