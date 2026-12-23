package com.taskmesh.backend.event;

import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.common.domain.EventType;
import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.LifecycleEventPayloads;

import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Objects;

@Service
public class LifecycleEventService {

    private final OutboxEventWriter writer;

    public LifecycleEventService(
            OutboxEventWriter writer
    ) {
        this.writer = writer;
    }

    public EventEnvelope appendJob(
            EventType eventType,
            Job job,
            Instant occurredAt
    ) {
        Objects.requireNonNull(job);
        Objects.requireNonNull(eventType);
        Objects.requireNonNull(occurredAt);

        var payload =
                new LifecycleEventPayloads.JobLifecycle(
                        persistedId(job.getId()),
                        job.getJobType(),
                        job.getStatus(),
                        job.getPriority(),
                        persistedVersion(job.getVersion())
                );

        return writer.append(
                eventType,
                payload,
                occurredAt
        );
    }

    public EventEnvelope appendSchedule(
            EventType eventType,
            JobSchedule schedule,
            Instant occurredAt
    ) {
        Objects.requireNonNull(schedule);
        Objects.requireNonNull(eventType);
        Objects.requireNonNull(occurredAt);

        var payload =
                new LifecycleEventPayloads.ScheduleLifecycle(
                        persistedId(schedule.getId()),
                        persistedId(schedule.getJobId()),
                        schedule.getScheduleType(),
                        schedule.getStatus(),
                        schedule.getTotalRuns(),
                        schedule.getMaxRuns(),
                        schedule.getNextRunAt(),
                        persistedVersion(schedule.getVersion())
                );

        return writer.append(
                eventType,
                payload,
                occurredAt
        );
    }

    public EventEnvelope appendExecution(
            EventType eventType,
            JobExecution execution,
            Instant occurredAt
    ) {
        Objects.requireNonNull(execution);
        Objects.requireNonNull(eventType);
        Objects.requireNonNull(occurredAt);

        var payload =
                new LifecycleEventPayloads.ExecutionLifecycle(
                        execution.getExecutionId(),
                        persistedId(execution.getJobId()),
                        execution.getScheduleId(),
                        execution.getJobType(),
                        execution.getPriority(),
                        execution.getTriggerType(),
                        execution.getStatus(),
                        execution.getAttemptCount(),
                        execution.getScheduledAt(),
                        execution.getCompletedAt(),
                        persistedVersion(execution.getVersion())
                );

        return writer.append(
                eventType,
                payload,
                occurredAt
        );
    }

    private static long persistedId(Long id) {

        if (id == null || id <= 0) {
            throw new IllegalArgumentException(
                    "Lifecycle event requires a persisted entity ID"
            );
        }

        return id;
    }

    private static long persistedVersion(Long version) {

        if (version == null || version < 0) {
            throw new IllegalArgumentException(
                    "Lifecycle event requires a persisted entity version"
            );
        }

        return version;
    }
}
