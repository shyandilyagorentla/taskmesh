package com.taskmesh.backend.schedule;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.event.LifecycleEventService;
import java.time.Instant;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobSchedule;

import com.taskmesh.backend.repository.AuditLogRepository;
import com.taskmesh.backend.repository.JobScheduleRepository;

import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.LinkedHashMap;
import java.util.Map;

import static com.taskmesh.backend.schedule.IntervalScheduleCalculator.Outcome;

@Service
public class FixedDelayCompletionService {

    public enum Result {
        NEXT_RUN_SCHEDULED,
        COMPLETED,
        WAITING,
        SKIPPED
    }

    private final EntityManager entityManager;

    private final JobScheduleRepository scheduleRepository;

    private final AuditLogRepository auditRepository;

    private final FixedDelayHistory history;

    private final LifecycleEventService lifecycleEvents;

    public FixedDelayCompletionService(
            EntityManager entityManager,
            JobScheduleRepository scheduleRepository,
            AuditLogRepository auditRepository,
            FixedDelayHistory history,
            LifecycleEventService lifecycleEvents
    ) {

        this.entityManager = entityManager;
        this.scheduleRepository = scheduleRepository;
        this.auditRepository = auditRepository;
        this.history = history;
        this.lifecycleEvents = lifecycleEvents;
    }

    @Transactional
    public Result reconcile(
            Long jobId,
            Long scheduleId
    ) {

        // Preserve the same lock order used by the
        // scheduled execution generator.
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
                || schedule.getScheduleType() != ScheduleType.FIXED_DELAY
                || schedule.getStatus() != ScheduleStatus.ACTIVE
                || schedule.getNextRunAt() != null
                || schedule.getTotalRuns() == 0) {

            return Result.SKIPPED;
        }

        var decision = history.resolve(schedule);

        if (decision.outcome() == Outcome.AWAITING_COMPLETION) {

            return Result.WAITING;
        }

        Map<String, Object> previous = snapshot(schedule);

        Result result;
        String action;

        if (decision.outcome() == Outcome.EXHAUSTED) {

            schedule.setStatus(ScheduleStatus.COMPLETED);
            schedule.setNextRunAt(null);

            result = Result.COMPLETED;
            action = "SCHEDULE_COMPLETED";

        } else {

            schedule.setNextRunAt(decision.nextRunAt());

            result = Result.NEXT_RUN_SCHEDULED;
            action = "SCHEDULE_CONTINUED";
        }

        scheduleRepository.saveAndFlush(schedule);

        recordAudit(schedule, action, previous);

        EventType eventType =
                result == Result.COMPLETED
                        ? EventType.SCHEDULE_COMPLETED
                        : EventType.SCHEDULE_UPDATED;

        lifecycleEvents.appendSchedule(
                eventType,
                schedule,
                Instant.now()
        );

        return result;
    }

    private static Map<String, Object> snapshot(
            JobSchedule schedule
    ) {

        Map<String, Object> state = new LinkedHashMap<>();

        state.put("status", schedule.getStatus().name());
        state.put("totalRuns", schedule.getTotalRuns());
        state.put("version", schedule.getVersion());

        state.put(
                "nextRunAt",
                schedule.getNextRunAt() == null
                        ? null
                        : schedule.getNextRunAt().toString()
        );

        return state;
    }

    private void recordAudit(
            JobSchedule schedule,
            String action,
            Map<String, Object> previous
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.SYSTEM);
        audit.setActorIdentifier("taskmesh-scheduler");

        audit.setAction(action);
        audit.setResourceType("SCHEDULE");
        audit.setResourceId(schedule.getId().toString());

        audit.setOutcome(AuditOutcome.SUCCESS);

        audit.setDescription(
                "Fixed-delay completion reconciliation"
        );

        audit.setPreviousState(previous);
        audit.setNewState(snapshot(schedule));

        audit.setMetadata(Map.of(
                "jobId", schedule.getJobId(),
                "scheduleType", "FIXED_DELAY"
        ));

        auditRepository.save(audit);
    }
}
