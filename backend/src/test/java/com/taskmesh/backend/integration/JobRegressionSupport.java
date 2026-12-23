package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;
import com.taskmesh.backend.security.JwtService;
import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.web.context.WebApplicationContext;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;

abstract class JobRegressionSupport {

    @Autowired
    protected WebApplicationContext applicationContext;

    @Autowired
    protected AppUserRepository userRepository;

    @Autowired
    protected JobRepository jobRepository;

    @Autowired
    protected JwtService jwtService;

    @Autowired
    protected JdbcTemplate jdbcTemplate;

    protected MockMvc mockMvc;

    protected AppUser actor;

    protected String accessToken;

    @BeforeEach
    void setupRegression() {

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        mockMvc = MockMvcBuilders
                .webAppContextSetup(applicationContext)
                .apply(springSecurity())
                .build();

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName("Job Regression Test User");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(UserRole.OPERATOR);
        user.setEnabled(true);

        actor = userRepository.saveAndFlush(user);

        accessToken = jwtService
                .issueAccessToken(actor)
                .getTokenValue();
    }

    @AfterEach
    void cleanupRegression() {

        if (actor == null) {
            return;
        }

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        jdbcTemplate.update(
                "DELETE FROM audit_logs WHERE actor_user_id = ?",
                actor.getId()
        );

        jdbcTemplate.update(
                """
                DELETE FROM outbox_events
                WHERE aggregate_type = 'JOB'
                  AND aggregate_id IN (
                      SELECT id::text
                      FROM jobs
                      WHERE created_by = ?
                  )
                """,
                actor.getId()
        );

        jdbcTemplate.update(
                "DELETE FROM jobs WHERE created_by = ?",
                actor.getId()
        );

        jdbcTemplate.update(
                "DELETE FROM app_users WHERE id = ?",
                actor.getId()
        );
    }

    protected Job createStoredJob(JobStatus status) {

        Job job = new Job();

        job.setCreatedBy(actor.getId());
        job.setName("Regression Job");
        job.setDescription("Regression configuration");
        job.setJobType(JobType.SIMULATION);
        job.setStatus(status);
        job.setPriority(JobPriority.NORMAL);
        job.setPayload(Map.of("durationMs", 500));
        job.setTimeoutSeconds(300);
        job.setMaxRetries(3);
        job.setRetryDelaySeconds(10);

        return jobRepository.saveAndFlush(job);
    }

    protected String configuration(String name) {

        return """
                {
                    "name": "%s",
                    "description": "Regression configuration",
                    "jobType": "SIMULATION",
                    "priority": "NORMAL",
                    "payload": {
                        "durationMs": 500
                    },
                    "timeoutSeconds": 300,
                    "maxRetries": 3,
                    "retryDelaySeconds": 10
                }
                """.formatted(name);
    }

    protected ResultActions create(String name)
            throws Exception {

        return mockMvc.perform(
                post("/api/jobs")
                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(configuration(name))
        );
    }

    protected ResultActions update(
            Long jobId,
            long version,
            String name
    ) throws Exception {

        return mockMvc.perform(
                put("/api/jobs/{id}", jobId)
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
                                        configuration(name),
                                        version
                                )
                        )
        );
    }

    protected ResultActions activate(
            Long jobId,
            long version
    ) throws Exception {

        return mockMvc.perform(
                post("/api/jobs/{id}/activate", jobId)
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

    protected long countAudits(Long jobId) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_user_id = ?
                  AND resource_type = 'JOB'
                  AND resource_id = ?
                """,
                Long.class,
                actor.getId(),
                jobId.toString()
        );
    }
}
