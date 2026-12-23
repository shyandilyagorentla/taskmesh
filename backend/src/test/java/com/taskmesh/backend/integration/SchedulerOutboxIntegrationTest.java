package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.backend.event.OutboxEventEnvelopeMapper;
import com.taskmesh.backend.repository.OutboxEventRepository;
import com.taskmesh.backend.schedule.FixedDelayCompletionService;
import com.taskmesh.backend.schedule.ScheduledExecutionGenerator;

import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class SchedulerOutboxIntegrationTest
        extends SchedulerRegressionSupport {

    @Autowired
    private OutboxEventRepository outboxRepository;

    private List<String> scheduleEvents(Long scheduleId) {

        return jdbcTemplate.queryForList(
                """
                SELECT event_type
                FROM outbox_events
                WHERE aggregate_type = 'SCHEDULE'
                  AND aggregate_id = ?
                ORDER BY id
                """,
                String.class,
                scheduleId.toString()
        );
    }

    private List<String> executionEvents(UUID executionId) {

        return jdbcTemplate.queryForList(
                """
                SELECT event_type
                FROM outbox_events
                WHERE aggregate_type = 'EXECUTION'
                  AND aggregate_id = ?
                ORDER BY id
                """,
                String.class,
                executionId.toString()
        );
    }

    private void assertScheduleEvents(
            JobSchedule schedule,
            String... expected
    ) {

        assertEquals(
                List.of(expected),
                scheduleEvents(schedule.getId())
        );
    }

    private void assertLatestSchedulePayload(
            JobSchedule schedule
    ) {

        UUID eventId = jdbcTemplate.queryForObject(
                """
                SELECT event_id
                FROM outbox_events
                WHERE aggregate_type = 'SCHEDULE'
                  AND aggregate_id = ?
                ORDER BY id DESC
                LIMIT 1
                """,
                UUID.class,
                schedule.getId().toString()
        );

        var stored = outboxRepository
                .findByEventId(eventId)
                .orElseThrow();

        assertEquals(
                OutboxStatus.PENDING,
                stored.getStatus()
        );

        assertEquals(
                "taskmesh.schedules.v1",
                stored.getTopic()
        );

        assertEquals(
                schedule.getId().toString(),
                stored.getPartitionKey()
        );

        var payload = OutboxEventEnvelopeMapper
                .toEnvelope(stored)
                .payload();

        assertEquals(
                schedule.getVersion(),
                payload.get("version")
        );

        assertEquals(
                schedule.getStatus().name(),
                payload.get("status")
        );

        assertEquals(
                schedule.getTotalRuns(),
                payload.get("totalRuns")
        );

        assertEquals(
                schedule.getNextRunAt() == null
                        ? null
                        : schedule.getNextRunAt().toString(),
                payload.get("nextRunAt")
        );
    }

    private void assertExecutionCreatedEvent(
            JobSchedule schedule
    ) {

        var execution = executionRepository
                .findByScheduleIdAndScheduledAt(
                        schedule.getId(),
                        START
                )
                .orElseThrow();

        assertEquals(
                List.of("EXECUTION_CREATED"),
                executionEvents(
                        execution.getExecutionId()
                )
        );

        UUID eventId = jdbcTemplate.queryForObject(
                """
                SELECT event_id
                FROM outbox_events
                WHERE aggregate_type = 'EXECUTION'
                  AND aggregate_id = ?
                """,
                UUID.class,
                execution.getExecutionId().toString()
        );

        var stored = outboxRepository
                .findByEventId(eventId)
                .orElseThrow();

        assertEquals(
                OutboxStatus.PENDING,
                stored.getStatus()
        );

        assertEquals(
                "taskmesh.executions.v1",
                stored.getTopic()
        );

        assertEquals(
                execution.getExecutionId().toString(),
                stored.getPartitionKey()
        );

        var event = OutboxEventEnvelopeMapper
                .toEnvelope(stored);

        assertEquals(
                START,
                event.occurredAt()
        );

        var payload = event.payload();

        assertEquals(
                execution.getExecutionId().toString(),
                payload.get("executionId")
        );

        assertEquals(
                schedule.getId(),
                payload.get("scheduleId")
        );

        assertEquals(
                execution.getJobId(),
                payload.get("jobId")
        );

        assertEquals(
                execution.getVersion(),
                payload.get("version")
        );

        assertEquals(
                "SCHEDULED",
                payload.get("status")
        );

        assertEquals(
                "SCHEDULED",
                payload.get("triggerType")
        );

        assertEquals(0, payload.get("attemptCount"));

        assertFalse(payload.containsKey("payload"));
        assertFalse(payload.containsKey("resultPayload"));

        Long audits = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND action = 'EXECUTION_CREATED'
                  AND actor_type = 'SYSTEM'
                """,
                Long.class,
                execution.getExecutionId().toString()
        );

        assertEquals(1L, audits);
    }

    @Test
    void shouldPersistFixedRateDispatchAndAdvancementEvents() {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.FIXED_RATE
        );

        assertEquals(
                ScheduledExecutionGenerator.Result.CREATED,
                generate(schedule)
        );

        schedule = reloadSchedule(schedule.getId());

        assertEquals(
                ScheduleStatus.ACTIVE,
                schedule.getStatus()
        );

        assertEquals(1L, schedule.getTotalRuns());

        assertEquals(
                START.plusSeconds(60),
                schedule.getNextRunAt()
        );

        assertExecutionCreatedEvent(schedule);

        assertScheduleEvents(
                schedule,
                "SCHEDULE_UPDATED"
        );

        assertLatestSchedulePayload(schedule);

        // Polling the same reference time must not
        // generate another execution or event.
        assertEquals(
                ScheduledExecutionGenerator.Result.SKIPPED,
                generate(schedule)
        );

        assertExecutionCreatedEvent(schedule);

        assertScheduleEvents(
                schedule,
                "SCHEDULE_UPDATED"
        );
    }

    @Test
    void shouldPersistOneTimeDispatchAndCompletionEvents() {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.ONE_TIME
        );

        assertEquals(
                ScheduledExecutionGenerator.Result.CREATED,
                generate(schedule)
        );

        schedule = reloadSchedule(schedule.getId());

        assertEquals(
                ScheduleStatus.COMPLETED,
                schedule.getStatus()
        );

        assertNull(schedule.getNextRunAt());

        assertEquals(1L, schedule.getTotalRuns());

        assertExecutionCreatedEvent(schedule);

        assertScheduleEvents(
                schedule,
                "SCHEDULE_COMPLETED"
        );

        assertLatestSchedulePayload(schedule);

        assertEquals(
                ScheduledExecutionGenerator.Result.SKIPPED,
                generate(schedule)
        );

        assertScheduleEvents(
                schedule,
                "SCHEDULE_COMPLETED"
        );
    }

    @Test
    void shouldPersistFixedDelayContinuationOnlyAfterCompletion() {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.FIXED_DELAY
        );

        assertEquals(
                ScheduledExecutionGenerator.Result.CREATED,
                generate(schedule)
        );

        schedule = reloadSchedule(schedule.getId());

        assertNull(schedule.getNextRunAt());

        assertExecutionCreatedEvent(schedule);

        assertScheduleEvents(
                schedule,
                "SCHEDULE_UPDATED"
        );

        assertEquals(
                FixedDelayCompletionService.Result.WAITING,
                completionService.reconcile(
                        job.getId(),
                        schedule.getId()
                )
        );

        assertScheduleEvents(
                schedule,
                "SCHEDULE_UPDATED"
        );

        finishExecution(
                schedule,
                START.plusSeconds(10)
        );

        assertEquals(
                FixedDelayCompletionService.Result
                        .NEXT_RUN_SCHEDULED,
                completionService.reconcile(
                        job.getId(),
                        schedule.getId()
                )
        );

        schedule = reloadSchedule(schedule.getId());

        assertEquals(
                START.plusSeconds(70),
                schedule.getNextRunAt()
        );

        assertScheduleEvents(
                schedule,
                "SCHEDULE_UPDATED",
                "SCHEDULE_UPDATED"
        );

        assertLatestSchedulePayload(schedule);

        assertEquals(
                FixedDelayCompletionService.Result.SKIPPED,
                completionService.reconcile(
                        job.getId(),
                        schedule.getId()
                )
        );

        assertScheduleEvents(
                schedule,
                "SCHEDULE_UPDATED",
                "SCHEDULE_UPDATED"
        );
    }

    @Test
    void shouldPersistFixedDelayCompletionWhenEndTimeIsExceeded() {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.FIXED_DELAY
        );

        schedule.setEndAt(
                START.plusSeconds(120)
        );

        schedule = scheduleRepository
                .saveAndFlush(schedule);

        assertEquals(
                ScheduledExecutionGenerator.Result.CREATED,
                generate(schedule)
        );

        schedule = reloadSchedule(schedule.getId());

        assertEquals(
                ScheduleStatus.ACTIVE,
                schedule.getStatus()
        );

        assertNull(schedule.getNextRunAt());

        finishExecution(
                schedule,
                START.plusSeconds(90)
        );

        assertEquals(
                FixedDelayCompletionService.Result.COMPLETED,
                completionService.reconcile(
                        job.getId(),
                        schedule.getId()
                )
        );

        schedule = reloadSchedule(schedule.getId());

        assertEquals(
                ScheduleStatus.COMPLETED,
                schedule.getStatus()
        );

        assertNull(schedule.getNextRunAt());

        assertEquals(1L, schedule.getTotalRuns());

        assertScheduleEvents(
                schedule,
                "SCHEDULE_UPDATED",
                "SCHEDULE_COMPLETED"
        );

        assertLatestSchedulePayload(schedule);
    }
}
