package com.taskmesh.backend.schedule;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.event.LifecycleEventService;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.entity.JobSchedule;

import com.taskmesh.backend.repository.AuditLogRepository;
import com.taskmesh.backend.repository.JobExecutionRepository;
import com.taskmesh.backend.repository.JobScheduleRepository;

import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.Objects;

import static com.taskmesh.backend.schedule
        .IntervalScheduleCalculator.Decision;

import static com.taskmesh.backend.schedule
        .IntervalScheduleCalculator.Outcome;

@Service
public class ScheduledExecutionGenerator {

    public enum Result {
        CREATED,
        SKIPPED,
        DUPLICATE
    }

    private final EntityManager entityManager;

    private final JobExecutionRepository executionRepository;

    private final JobScheduleRepository scheduleRepository;

    private final AuditLogRepository auditRepository;

    private final LifecycleEventService lifecycleEvents;

    public ScheduledExecutionGenerator(
            EntityManager entityManager,
            JobExecutionRepository executionRepository,
            JobScheduleRepository scheduleRepository,
            AuditLogRepository auditRepository,
            LifecycleEventService lifecycleEvents
    ) {

        this.entityManager = entityManager;
        this.executionRepository = executionRepository;
        this.scheduleRepository = scheduleRepository;
        this.auditRepository = auditRepository;
        this.lifecycleEvents = lifecycleEvents;
    }

    @Transactional
    public Result generate(
            Long jobId,
            Long scheduleId,
            Instant referenceTime
    ) {

        Instant now = Objects.requireNonNull(referenceTime)
                .truncatedTo(ChronoUnit.MICROS);

        // Consistent lock ordering: parent job first.
        Job job = entityManager.find(
                Job.class,
                jobId,
                LockModeType.PESSIMISTIC_WRITE
        );

        if (job == null
                || job.getStatus() != JobStatus.ACTIVE) {

            return Result.SKIPPED;
        }

        JobSchedule schedule = entityManager.find(
                JobSchedule.class,
                scheduleId,
                LockModeType.PESSIMISTIC_WRITE
        );

        if (schedule == null
                || !jobId.equals(schedule.getJobId())
                || schedule.getStatus() != ScheduleStatus.ACTIVE) {

            return Result.SKIPPED;
        }

        Instant scheduledAt = schedule.getNextRunAt();

        if (scheduledAt == null
                || scheduledAt.isAfter(now)) {

            return Result.SKIPPED;
        }

        if (schedule.getMaxRuns() != null
                && schedule.getTotalRuns()
                    >= schedule.getMaxRuns()) {

            return Result.SKIPPED;
        }

        if (executionRepository
                .existsByScheduleIdAndScheduledAt(
                        scheduleId,
                        scheduledAt
                )) {

            return Result.DUPLICATE;
        }

        long runsAfterDispatch = Math.addExact(
                schedule.getTotalRuns(),
                1L
        );

        Decision decision =
                calculateContinuation(
                        schedule,
                        scheduledAt,
                        runsAfterDispatch
                );

        JobExecution execution = new JobExecution();

        execution.setJobId(job.getId());
        execution.setScheduleId(schedule.getId());
        execution.setTriggerType(TriggerType.SCHEDULED);

        execution.setJobType(job.getJobType());
        execution.setPriority(job.getPriority());
        execution.setPayload(job.getPayload());

        execution.setTimeoutSeconds(
                job.getTimeoutSeconds()
        );

        execution.setMaxRetries(
                job.getMaxRetries()
        );

        execution.setRetryDelaySeconds(
                job.getRetryDelaySeconds()
        );

        execution.setRetryStrategy(
                job.getRetryStrategy()
        );

        execution.setRetryMaxDelaySeconds(
                job.getRetryMaxDelaySeconds()
        );

        execution.setRetryJitterPercent(
                job.getRetryJitterPercent()
        );

        execution.setAttemptCount(0);
        execution.setScheduledAt(scheduledAt);
        execution.setAvailableAt(now);

        JobExecution saved =
                executionRepository.saveAndFlush(execution);

        schedule.setLastRunAt(scheduledAt);
        schedule.setTotalRuns(runsAfterDispatch);

        applyDecision(schedule, decision, now);

        scheduleRepository.saveAndFlush(schedule);

        recordAudit(saved, schedule);

        lifecycleEvents.appendExecution(
                EventType.EXECUTION_CREATED,
                saved,
                now
        );

        EventType scheduleEventType =
                schedule.getStatus() == ScheduleStatus.COMPLETED
                        ? EventType.SCHEDULE_COMPLETED
                        : EventType.SCHEDULE_UPDATED;

        lifecycleEvents.appendSchedule(
                scheduleEventType,
                schedule,
                now
        );

        return Result.CREATED;
    }

    private Decision calculateContinuation(
            JobSchedule schedule,
            Instant scheduledAt,
            long runsAfterDispatch
    ) {

        if (schedule.getScheduleType()
                == ScheduleType.CRON) {

            return CronScheduleCalculator.afterDispatch(
                    schedule,
                    scheduledAt,
                    runsAfterDispatch
            );
        }

        return IntervalScheduleCalculator.afterDispatch(
                schedule,
                scheduledAt,
                runsAfterDispatch
        );
    }

    private void applyDecision(
            JobSchedule schedule,
            Decision decision,
            Instant now
    ) {

        if (decision.outcome() == Outcome.EXHAUSTED) {

            complete(schedule);

            return;
        }

        if (decision.outcome()
                == Outcome.AWAITING_COMPLETION) {

            schedule.setNextRunAt(null);

            return;
        }

        Instant next = decision.nextRunAt();

        // Misfire policy:
        // Create one overdue occurrence, then skip the
        // remaining missed recurring occurrences.
        if (!next.isAfter(now)) {

            next = ScheduleFirstOccurrence.calculate(
                    schedule,
                    now.plusNanos(1000)
            );
        }

        if (next == null) {

            complete(schedule);

        } else {

            schedule.setNextRunAt(next);
        }
    }

    private void complete(JobSchedule schedule) {

        schedule.setStatus(ScheduleStatus.COMPLETED);
        schedule.setNextRunAt(null);
    }

    private void recordAudit(
            JobExecution execution,
            JobSchedule schedule
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.SYSTEM);
        audit.setActorIdentifier("taskmesh-scheduler");

        audit.setAction("EXECUTION_CREATED");
        audit.setResourceType("EXECUTION");

        audit.setResourceId(
                execution.getExecutionId().toString()
        );

        audit.setOutcome(AuditOutcome.SUCCESS);

        audit.setDescription(
                "Execution generated from a due schedule"
        );

        audit.setNewState(Map.of(
                "status", execution.getStatus().name(),
                "triggerType", "SCHEDULED",
                "scheduledAt",
                    execution.getScheduledAt().toString(),
                "availableAt",
                    execution.getAvailableAt().toString()
        ));

        audit.setMetadata(Map.of(
                "jobId", execution.getJobId(),
                "scheduleId", schedule.getId(),
                "totalRuns", schedule.getTotalRuns(),
                "scheduleStatus", schedule.getStatus().name()
        ));

        auditRepository.save(audit);
    }
}
