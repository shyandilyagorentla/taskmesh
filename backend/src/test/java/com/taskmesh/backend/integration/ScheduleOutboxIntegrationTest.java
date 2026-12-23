package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.backend.event.OutboxEventEnvelopeMapper;
import com.taskmesh.backend.repository.OutboxEventRepository;

import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.ResultActions;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
class ScheduleOutboxIntegrationTest
        extends SchedulerRegressionSupport {

    @Autowired
    private OutboxEventRepository outboxRepository;

    private String configuration(
            Instant startAt,
            long intervalSeconds
    ) {
        return """
                {
                    "scheduleType": "FIXED_DELAY",
                    "timezone": "UTC",
                    "startAt": "%s",
                    "intervalSeconds": %d,
                    "maxRuns": 5
                }
                """.formatted(
                        startAt.toString(),
                        intervalSeconds
                );
    }

    private JobSchedule createScheduleThroughApi()
            throws Exception {

        var job = createStoredJob(JobStatus.ACTIVE);

        Instant startAt = Instant.now()
                .plusSeconds(3600)
                .truncatedTo(ChronoUnit.MICROS);

        mockMvc.perform(
                post(
                        "/api/jobs/{jobId}/schedules",
                        job.getId()
                )
                .header(
                        "Authorization",
                        "Bearer " + accessToken
                )
                .contentType(MediaType.APPLICATION_JSON)
                .content(configuration(startAt, 60))
        ).andExpect(status().isCreated());

        Long scheduleId = jdbcTemplate.queryForObject(
                """
                SELECT id
                FROM job_schedules
                WHERE job_id = ?
                """,
                Long.class,
                job.getId()
        );

        return reloadSchedule(scheduleId);
    }

    private ResultActions transition(
            JobSchedule schedule,
            String action,
            long version
    ) throws Exception {

        return mockMvc.perform(
                post(
                        "/api/schedules/{id}/{action}",
                        schedule.getId(),
                        action
                )
                .header(
                        "Authorization",
                        "Bearer " + accessToken
                )
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                        """
                        {"expectedVersion": %d}
                        """.formatted(version)
                )
        );
    }

    private ResultActions transition(
            JobSchedule schedule,
            String action
    ) throws Exception {

        return transition(
                schedule,
                action,
                schedule.getVersion()
        );
    }

    private List<String> eventTypes(Long scheduleId) {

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

    private void assertEvents(
            Long scheduleId,
            String... expected
    ) {

        assertEquals(
                List.of(expected),
                eventTypes(scheduleId)
        );
    }

    private void assertLatestEventMatchesSchedule(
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

        assertEquals(0, stored.getPublishAttempts());

        var event = OutboxEventEnvelopeMapper
                .toEnvelope(stored);

        var payload = event.payload();

        assertEquals(
                schedule.getId(),
                payload.get("scheduleId")
        );

        assertEquals(
                schedule.getJobId(),
                payload.get("jobId")
        );

        assertEquals(
                schedule.getStatus().name(),
                payload.get("status")
        );

        assertEquals(
                schedule.getScheduleType().name(),
                payload.get("scheduleType")
        );

        assertEquals(
                schedule.getVersion(),
                payload.get("version")
        );

        assertEquals(
                schedule.getTotalRuns(),
                payload.get("totalRuns")
        );

        assertEquals(
                schedule.getMaxRuns(),
                payload.get("maxRuns")
        );

        assertEquals(
                schedule.getNextRunAt() == null
                        ? null
                        : schedule.getNextRunAt().toString(),
                payload.get("nextRunAt")
        );
    }

    @Test
    void shouldPersistScheduleCreationEvent()
            throws Exception {

        JobSchedule schedule =
                createScheduleThroughApi();

        assertEquals(
                ScheduleStatus.PAUSED,
                schedule.getStatus()
        );

        assertEvents(
                schedule.getId(),
                "SCHEDULE_CREATED"
        );

        assertLatestEventMatchesSchedule(schedule);
    }

    @Test
    void shouldPersistScheduleLifecycleEvents()
            throws Exception {

        JobSchedule schedule =
                createScheduleThroughApi();

        transition(schedule, "resume")
                .andExpect(status().isOk());

        schedule = reloadSchedule(schedule.getId());

        assertEquals(
                ScheduleStatus.ACTIVE,
                schedule.getStatus()
        );

        assertNotNull(schedule.getNextRunAt());

        assertLatestEventMatchesSchedule(schedule);

        transition(schedule, "pause")
                .andExpect(status().isOk());

        schedule = reloadSchedule(schedule.getId());

        assertEquals(
                ScheduleStatus.PAUSED,
                schedule.getStatus()
        );

        assertNull(schedule.getNextRunAt());

        assertLatestEventMatchesSchedule(schedule);

        transition(schedule, "resume")
                .andExpect(status().isOk());

        schedule = reloadSchedule(schedule.getId());

        assertLatestEventMatchesSchedule(schedule);

        transition(schedule, "cancel")
                .andExpect(status().isOk());

        schedule = reloadSchedule(schedule.getId());

        assertEquals(
                ScheduleStatus.CANCELLED,
                schedule.getStatus()
        );

        assertLatestEventMatchesSchedule(schedule);

        assertEvents(
                schedule.getId(),
                "SCHEDULE_CREATED",
                "SCHEDULE_RESUMED",
                "SCHEDULE_PAUSED",
                "SCHEDULE_RESUMED",
                "SCHEDULE_CANCELLED"
        );
    }

    @Test
    void shouldNotCreateEventsForReadsAndRejectedTransitions()
            throws Exception {

        JobSchedule schedule =
                createScheduleThroughApi();

        mockMvc.perform(
                get(
                        "/api/schedules/{id}",
                        schedule.getId()
                )
                .header(
                        "Authorization",
                        "Bearer " + accessToken
                )
        ).andExpect(status().isOk());

        mockMvc.perform(
                get(
                        "/api/jobs/{jobId}/schedules",
                        schedule.getJobId()
                )
                .header(
                        "Authorization",
                        "Bearer " + accessToken
                )
        ).andExpect(status().isOk());

        transition(
                schedule,
                "resume",
                schedule.getVersion() + 1
        ).andExpect(status().isConflict());

        assertEvents(
                schedule.getId(),
                "SCHEDULE_CREATED"
        );

        assertEquals(
                ScheduleStatus.PAUSED,
                reloadSchedule(
                        schedule.getId()
                ).getStatus()
        );
    }

    @Test
    void shouldPersistScheduleConfigurationUpdate()
            throws Exception {

        JobSchedule schedule =
                createScheduleThroughApi();

        long originalVersion =
                schedule.getVersion();

        mockMvc.perform(
                put(
                        "/api/schedules/{id}",
                        schedule.getId()
                )
                .header(
                        "Authorization",
                        "Bearer " + accessToken
                )
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                        """
                        {
                            "configuration": %s,
                            "expectedVersion": %d
                        }
                        """.formatted(
                                configuration(
                                        schedule.getStartAt(),
                                        120
                                ),
                                originalVersion
                        )
                )
        ).andExpect(status().isOk());

        schedule = reloadSchedule(schedule.getId());

        assertEquals(
                ScheduleStatus.PAUSED,
                schedule.getStatus()
        );

        assertEquals(
                120L,
                schedule.getIntervalSeconds()
        );

        assertEquals(
                originalVersion + 1,
                schedule.getVersion()
        );

        assertEvents(
                schedule.getId(),
                "SCHEDULE_CREATED",
                "SCHEDULE_UPDATED"
        );

        assertLatestEventMatchesSchedule(schedule);
    }
}
