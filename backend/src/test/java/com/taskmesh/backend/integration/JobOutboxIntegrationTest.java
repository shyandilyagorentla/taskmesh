package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.event.OutboxEventEnvelopeMapper;
import com.taskmesh.backend.repository.OutboxEventRepository;
import com.taskmesh.common.domain.JobStatus;
import com.taskmesh.common.domain.OutboxStatus;
import com.taskmesh.common.event.EventJsonCodec;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.ResultActions;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
class JobOutboxIntegrationTest extends JobRegressionSupport {

    @Autowired
    private OutboxEventRepository outboxRepository;

    private Job createJob(String name) throws Exception {

        create(name)
                .andExpect(status().isCreated());

        Long jobId = jdbcTemplate.queryForObject(
                """
                SELECT id
                FROM jobs
                WHERE created_by = ?
                  AND name = ?
                """,
                Long.class,
                actor.getId(),
                name
        );

        return reload(jobId);
    }

    private Job reload(Long jobId) {
        return jobRepository.findById(jobId)
                .orElseThrow();
    }

    private List<String> eventTypes(Long jobId) {

        return jdbcTemplate.queryForList(
                """
                SELECT event_type
                FROM outbox_events
                WHERE aggregate_type = 'JOB'
                  AND aggregate_id = ?
                ORDER BY id
                """,
                String.class,
                jobId.toString()
        );
    }

    private void assertEvents(
            Long jobId,
            String... expected
    ) {
        assertEquals(
                List.of(expected),
                eventTypes(jobId)
        );
    }

    private ResultActions transition(
            Job job,
            String action
    ) throws Exception {

        return mockMvc.perform(
                post(
                        "/api/jobs/{id}/{action}",
                        job.getId(),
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
                        """.formatted(job.getVersion())
                )
        );
    }

    private void assertLatestEventMatchesJob(Job job) {

        UUID eventId = jdbcTemplate.queryForObject(
                """
                SELECT event_id
                FROM outbox_events
                WHERE aggregate_type = 'JOB'
                  AND aggregate_id = ?
                ORDER BY id DESC
                LIMIT 1
                """,
                UUID.class,
                job.getId().toString()
        );

        var stored = outboxRepository
                .findByEventId(eventId)
                .orElseThrow();

        assertEquals(
                OutboxStatus.PENDING,
                stored.getStatus()
        );

        assertEquals(
                "taskmesh.jobs.v1",
                stored.getTopic()
        );

        assertEquals(
                job.getId().toString(),
                stored.getPartitionKey()
        );

        var envelope = OutboxEventEnvelopeMapper
                .toEnvelope(stored);

        assertEquals(
                job.getId(),
                envelope.payload().get("jobId")
        );

        assertEquals(
                job.getVersion(),
                envelope.payload().get("version")
        );

        assertEquals(
                job.getStatus().name(),
                envelope.payload().get("status")
        );

        assertEquals(
                job.getJobType().name(),
                envelope.payload().get("jobType")
        );

        assertEquals(
                job.getPriority().name(),
                envelope.payload().get("priority")
        );

        assertEquals(0, stored.getPublishAttempts());

        assertFalse(
                envelope.payload().containsKey("payload")
        );

        assertFalse(
                envelope.payload().containsKey("name")
        );

        var codec = new EventJsonCodec();

        assertEquals(
                envelope,
                codec.decode(
                        stored.getTopic(),
                        stored.getPartitionKey(),
                        codec.encode(envelope)
                )
        );
    }

    @Test
    void shouldCreateJobAuditAndOutboxEvent()
            throws Exception {

        Job job = createJob("Outbox Creation");

        assertEquals(
                JobStatus.DRAFT,
                job.getStatus()
        );

        assertEvents(
                job.getId(),
                "JOB_CREATED"
        );

        assertEquals(1L, countAudits(job.getId()));

        assertLatestEventMatchesJob(job);
    }

    @Test
    void shouldPublishOnlyActualConfigurationChanges()
            throws Exception {

        Job job = createJob("Original Name");

        update(
                job.getId(),
                job.getVersion(),
                "Updated Name"
        ).andExpect(status().isOk());

        job = reload(job.getId());

        assertEquals(
                "Updated Name",
                job.getName()
        );

        assertEvents(
                job.getId(),
                "JOB_CREATED",
                "JOB_UPDATED"
        );

        assertLatestEventMatchesJob(job);

        Long currentVersion = job.getVersion();

        update(
                job.getId(),
                currentVersion,
                "Updated Name"
        ).andExpect(status().isOk());

        job = reload(job.getId());

        assertEquals(
                currentVersion,
                job.getVersion()
        );

        assertEvents(
                job.getId(),
                "JOB_CREATED",
                "JOB_UPDATED"
        );

        assertEquals(2L, countAudits(job.getId()));
    }

    @Test
    void shouldPersistEveryJobLifecycleTransition()
            throws Exception {

        Job job = createJob("Lifecycle Job");

        transition(job, "activate")
                .andExpect(status().isOk());

        job = reload(job.getId());

        assertEquals(JobStatus.ACTIVE, job.getStatus());

        assertLatestEventMatchesJob(job);

        transition(job, "pause")
                .andExpect(status().isOk());

        job = reload(job.getId());

        assertEquals(JobStatus.PAUSED, job.getStatus());

        assertLatestEventMatchesJob(job);

        transition(job, "resume")
                .andExpect(status().isOk());

        job = reload(job.getId());

        assertEquals(JobStatus.ACTIVE, job.getStatus());

        assertLatestEventMatchesJob(job);

        transition(job, "archive")
                .andExpect(status().isOk());

        job = reload(job.getId());

        assertEquals(JobStatus.ARCHIVED, job.getStatus());

        assertLatestEventMatchesJob(job);

        assertEvents(
                job.getId(),
                "JOB_CREATED",
                "JOB_ACTIVATED",
                "JOB_PAUSED",
                "JOB_ACTIVATED",
                "JOB_ARCHIVED"
        );

        assertEquals(5L, countAudits(job.getId()));
    }

    @Test
    void shouldNotWriteEventsForReadsOrRejectedOperations()
            throws Exception {

        Job job = createJob("Rejected Operations");

        mockMvc.perform(
                get("/api/jobs/{id}", job.getId())
                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )
        ).andExpect(status().isOk());

        mockMvc.perform(
                get("/api/jobs")
                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )
        ).andExpect(status().isOk());

        activate(
                job.getId(),
                job.getVersion() + 1
        ).andExpect(status().isConflict());

        transition(job, "pause")
                .andExpect(status().isConflict());

        assertEvents(
                job.getId(),
                "JOB_CREATED"
        );

        assertEquals(1L, countAudits(job.getId()));

        assertEquals(
                JobStatus.DRAFT,
                reload(job.getId()).getStatus()
        );
    }
}
