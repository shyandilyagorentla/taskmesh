package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.*;
import com.taskmesh.backend.repository.*;
import com.taskmesh.backend.security.JwtService;
import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.domain.PageRequest;

import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.context.WebApplicationContext;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class ExecutionManagementIntegrationTest {

    @Autowired
    private WebApplicationContext applicationContext;

    @Autowired
    private AppUserRepository userRepository;

    @Autowired
    private JobRepository jobRepository;

    @Autowired
    private JobExecutionRepository executionRepository;

    @Autowired
    private JwtService jwtService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private EntityManager entityManager;

    private MockMvc mockMvc;

    private AppUser owner;

    @BeforeEach
    void setup() {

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

        owner = user(UserRole.OPERATOR);
    }

    private AppUser user(UserRole role) {

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName("Execution Management Test");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(role);
        user.setEnabled(true);

        return userRepository.saveAndFlush(user);
    }

    private Job job(JobStatus status) {

        Job job = new Job();

        job.setCreatedBy(owner.getId());
        job.setName("Execution Management Test Job");
        job.setJobType(JobType.SIMULATION);
        job.setStatus(status);
        job.setPriority(JobPriority.HIGH);

        job.setPayload(Map.of("durationMs", 500));

        job.setTimeoutSeconds(120);
        job.setMaxRetries(2);
        job.setRetryDelaySeconds(15);

        return jobRepository.saveAndFlush(job);
    }

    private JobExecution execution(
            Job job,
            ExecutionStatus status
    ) {

        JobExecution execution = new JobExecution();

        execution.setJobId(job.getId());
        execution.setTriggeredBy(owner.getId());
        execution.setTriggerType(TriggerType.MANUAL);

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

        Instant now = Instant.now()
                .truncatedTo(ChronoUnit.MICROS);

        execution.setScheduledAt(now);
        execution.setAvailableAt(now);

        if (status == ExecutionStatus.QUEUED) {

            execution.transitionTo(
                    ExecutionStatus.QUEUED
            );

            execution.setQueuedAt(now);

        } else if (status == ExecutionStatus.CANCELLED) {

            execution.transitionTo(
                    ExecutionStatus.CANCELLED
            );

            execution.setCompletedAt(now);

        } else {

            assertEquals(
                    ExecutionStatus.SCHEDULED,
                    status
            );
        }

        return executionRepository.saveAndFlush(execution);
    }

    private ResultActions call(
            AppUser actor,
            HttpMethod method,
            String path,
            String body
    ) throws Exception {

        var request = request(method, path);

        if (actor != null) {

            request.header(
                    "Authorization",
                    "Bearer " + jwtService
                            .issueAccessToken(actor)
                            .getTokenValue()
            );
        }

        if (body != null) {

            request.contentType(
                    MediaType.APPLICATION_JSON
            );

            request.content(body);
        }

        return mockMvc.perform(request);
    }

    private ResultActions trigger(
            AppUser actor,
            Job job
    ) throws Exception {

        return call(
                actor,
                HttpMethod.POST,
                "/api/jobs/" + job.getId() + "/executions",
                null
        );
    }

    private ResultActions retrieve(
            AppUser actor,
            JobExecution execution
    ) throws Exception {

        return call(
                actor,
                HttpMethod.GET,
                "/api/executions/"
                        + execution.getExecutionId(),
                null
        );
    }

    private ResultActions cancel(
            AppUser actor,
            JobExecution execution,
            long version
    ) throws Exception {

        return call(
                actor,
                HttpMethod.POST,
                "/api/executions/"
                        + execution.getExecutionId()
                        + "/cancel",
                """
                {"expectedVersion": %d}
                """.formatted(version)
        );
    }

    @Test
    void shouldTriggerManualExecutionWithConfigurationSnapshot()
            throws Exception {

        Job job = job(JobStatus.ACTIVE);

        trigger(owner, job)
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.executionId").isNotEmpty())
                .andExpect(jsonPath("$.triggerType").value("MANUAL"))
                .andExpect(jsonPath("$.status").value("SCHEDULED"))
                .andExpect(jsonPath("$.triggeredBy").value(owner.getId()))
                .andExpect(jsonPath("$.scheduleId").isEmpty())
                .andExpect(jsonPath("$.priority").value("HIGH"))
                .andExpect(jsonPath("$.payload.durationMs").value(500))
                .andExpect(jsonPath("$.timeoutSeconds").value(120))
                .andExpect(jsonPath("$.maxRetries").value(2))
                .andExpect(jsonPath("$.retryDelaySeconds").value(15))
                .andExpect(jsonPath("$.attemptCount").value(0));

        entityManager.flush();
        entityManager.clear();

        var persisted = executionRepository
                .findByJobId(
                        job.getId(),
                        PageRequest.of(0, 1)
                )
                .getContent()
                .getFirst();

        assertEquals(
                TriggerType.MANUAL,
                persisted.getTriggerType()
        );

        assertEquals(
                persisted.getScheduledAt(),
                persisted.getAvailableAt()
        );

        assertEquals(
                1L,
                executionRepository.countByJobId(job.getId())
        );

        Long audits = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_user_id = ?
                  AND action = 'EXECUTION_CREATED'
                  AND resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND outcome = 'SUCCESS'
                """,
                Long.class,
                owner.getId(),
                persisted.getExecutionId().toString()
        );

        assertEquals(1L, audits);
    }

    @Test
    void shouldRejectManualTriggerForInactiveJobs()
            throws Exception {

        for (JobStatus state : new JobStatus[]{
                JobStatus.DRAFT,
                JobStatus.PAUSED,
                JobStatus.ARCHIVED
        }) {

            Job job = job(state);

            trigger(owner, job)
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.errorCode")
                            .value("INVALID_JOB_STATUS"));

            assertEquals(
                    0L,
                    executionRepository.countByJobId(
                            job.getId()
                    )
            );
        }
    }

    @Test
    void shouldRetrieveOwnedExecutionByPublicUuid()
            throws Exception {

        Job job = job(JobStatus.ACTIVE);

        JobExecution execution = execution(
                job, ExecutionStatus.SCHEDULED
        );

        retrieve(owner, execution)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.executionId")
                        .value(execution.getExecutionId().toString()))
                .andExpect(jsonPath("$.jobId")
                        .value(job.getId()));

        job.setStatus(JobStatus.ARCHIVED);
        jobRepository.saveAndFlush(job);

        retrieve(owner, execution)
                .andExpect(status().isOk());
    }

    @Test
    void shouldHideExecutionsFromOtherOperators()
            throws Exception {

        AppUser other = user(UserRole.OPERATOR);

        Job job = job(JobStatus.ACTIVE);

        JobExecution execution = execution(
                job, ExecutionStatus.SCHEDULED
        );

        trigger(other, job)
                .andExpect(status().isNotFound());

        retrieve(other, execution)
                .andExpect(status().isNotFound());

        cancel(other, execution, execution.getVersion())
                .andExpect(status().isNotFound());

        call(
                other,
                HttpMethod.GET,
                "/api/jobs/" + job.getId() + "/executions",
                null
        ).andExpect(status().isNotFound());
    }

    @Test
    void shouldAllowAdministratorToManageOtherUsersExecutions()
            throws Exception {

        AppUser admin = user(UserRole.ADMIN);

        Job job = job(JobStatus.ACTIVE);

        trigger(admin, job)
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.triggeredBy")
                        .value(admin.getId()));

        JobExecution execution = executionRepository
                .findByJobId(
                        job.getId(),
                        PageRequest.of(0, 1)
                )
                .getContent()
                .getFirst();

        retrieve(admin, execution)
                .andExpect(status().isOk());

        cancel(admin, execution, execution.getVersion())
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status")
                        .value("CANCELLED"));
    }

    @Test
    void shouldRestrictViewerToReadOnlyAccess()
            throws Exception {

        Job job = job(JobStatus.ACTIVE);

        JobExecution execution = execution(
                job, ExecutionStatus.SCHEDULED
        );

        owner.setRole(UserRole.VIEWER);
        userRepository.saveAndFlush(owner);

        retrieve(owner, execution)
                .andExpect(status().isOk());

        trigger(owner, job)
                .andExpect(status().isForbidden());

        cancel(owner, execution, execution.getVersion())
                .andExpect(status().isForbidden());
    }

    @Test
    void shouldFilterAndPaginateExecutions()
            throws Exception {

        Job job = job(JobStatus.ACTIVE);

        execution(job, ExecutionStatus.SCHEDULED);

        JobExecution queued = execution(
                job, ExecutionStatus.QUEUED
        );

        execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.QUEUED
        );

        mockMvc.perform(
                get("/api/jobs/{id}/executions", job.getId())
                        .header(
                                "Authorization",
                                "Bearer " + jwtService
                                        .issueAccessToken(owner)
                                        .getTokenValue()
                        )
                        .param("status", "QUEUED")
                        .param("size", "1")
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.totalPages").value(1))
                .andExpect(jsonPath("$.content[0].executionId")
                        .value(queued.getExecutionId().toString()));
    }

    @Test
    void shouldRejectInvalidQueryParameters()
            throws Exception {

        Job job = job(JobStatus.ACTIVE);

        String token = jwtService
                .issueAccessToken(owner)
                .getTokenValue();

        for (String[] parameter : new String[][]{
                {"page", "-1"},
                {"size", "101"},
                {"status", "INVALID"},
                {"page", "invalid"}
        }) {

            mockMvc.perform(
                    get("/api/jobs/{id}/executions", job.getId())
                            .header(
                                    "Authorization",
                                    "Bearer " + token
                            )
                            .param(
                                    parameter[0],
                                    parameter[1]
                            )
            )
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.errorCode")
                            .value("INVALID_EXECUTION_QUERY"));
        }

        call(
                owner,
                HttpMethod.GET,
                "/api/executions/not-a-uuid",
                null
        )
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_EXECUTION_QUERY"));
    }

    @Test
    void shouldRejectUnauthenticatedExecutionRequests()
            throws Exception {

        Job job = job(JobStatus.ACTIVE);

        JobExecution execution = execution(
                job, ExecutionStatus.SCHEDULED
        );

        trigger(null, job)
                .andExpect(status().isUnauthorized());

        retrieve(null, execution)
                .andExpect(status().isUnauthorized());

        cancel(null, execution, execution.getVersion())
                .andExpect(status().isUnauthorized());
    }

    @Test
    void shouldCancelScheduledExecutionAndPersistAudit()
            throws Exception {

        JobExecution execution = execution(
                job(JobStatus.ACTIVE),
                ExecutionStatus.SCHEDULED
        );

        long version = execution.getVersion();

        cancel(owner, execution, version)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"))
                .andExpect(jsonPath("$.completedAt").isNotEmpty())
                .andExpect(jsonPath("$.cancellationRequestedAt").isNotEmpty())
                .andExpect(jsonPath("$.version").value(version + 1));

        entityManager.flush();
        entityManager.clear();

        JobExecution persisted = executionRepository
                .findByExecutionId(
                        execution.getExecutionId()
                )
                .orElseThrow();

        assertEquals(
                ExecutionStatus.CANCELLED,
                persisted.getStatus()
        );

        Long audits = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_user_id = ?
                  AND action = 'EXECUTION_CANCELLED'
                  AND resource_type = 'EXECUTION'
                  AND resource_id = ?
                  AND outcome = 'SUCCESS'
                """,
                Long.class,
                owner.getId(),
                execution.getExecutionId().toString()
        );

        assertEquals(1L, audits);
    }

    @Test
    void shouldCancelQueuedExecutionForArchivedJob()
            throws Exception {

        Job job = job(JobStatus.ARCHIVED);

        JobExecution execution = execution(
                job, ExecutionStatus.QUEUED
        );

        cancel(owner, execution, execution.getVersion())
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"));
    }

    @Test
    void shouldRejectStaleVersionsAndTerminalCancellation()
            throws Exception {

        Job job = job(JobStatus.ACTIVE);

        JobExecution scheduled = execution(
                job, ExecutionStatus.SCHEDULED
        );

        cancel(
                owner,
                scheduled,
                scheduled.getVersion() + 1
        )
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode")
                        .value("EXECUTION_VERSION_CONFLICT"));

        JobExecution cancelled = execution(
                job, ExecutionStatus.CANCELLED
        );

        cancel(
                owner,
                cancelled,
                cancelled.getVersion()
        )
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_EXECUTION_TRANSITION"));
    }


    @Test
    void shouldPreserveManualExecutionRetryPolicySnapshot()
            throws Exception {

        Job parent = job(JobStatus.ACTIVE);

        parent.setRetryStrategy(
                RetryStrategy.EXPONENTIAL
        );

        parent.setRetryMaxDelaySeconds(120);
        parent.setRetryJitterPercent(25);

        parent = jobRepository.saveAndFlush(parent);

        Long parentId = parent.getId();

        trigger(owner, parent)
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.triggerType")
                        .value("MANUAL"))
                .andExpect(jsonPath("$.retryStrategy")
                        .value("EXPONENTIAL"))
                .andExpect(jsonPath("$.retryDelaySeconds")
                        .value(15))
                .andExpect(jsonPath("$.retryMaxDelaySeconds")
                        .value(120))
                .andExpect(jsonPath("$.retryJitterPercent")
                        .value(25))
                .andExpect(jsonPath("$.maxRetries")
                        .value(2))
                .andExpect(jsonPath("$.attemptCount")
                        .value(0));

        entityManager.flush();
        entityManager.clear();

        JobExecution snapshot = executionRepository
                .findByJobId(
                        parentId,
                        PageRequest.of(0, 1)
                )
                .getContent()
                .getFirst();

        UUID executionId = snapshot.getExecutionId();

        assertEquals(
                RetryStrategy.EXPONENTIAL,
                snapshot.getRetryStrategy()
        );

        assertEquals(
                120,
                snapshot.getRetryMaxDelaySeconds()
        );

        assertEquals(
                25,
                snapshot.getRetryJitterPercent()
        );

        Job updated = jobRepository
                .findById(parentId)
                .orElseThrow();

        updated.setStatus(JobStatus.PAUSED);

        updated.setRetryStrategy(
                RetryStrategy.FIXED
        );

        updated.setRetryDelaySeconds(30);
        updated.setRetryMaxDelaySeconds(300);
        updated.setRetryJitterPercent(0);
        updated.setMaxRetries(5);

        jobRepository.saveAndFlush(updated);

        entityManager.clear();

        JobExecution unchanged = executionRepository
                .findByExecutionId(executionId)
                .orElseThrow();

        assertEquals(
                RetryStrategy.EXPONENTIAL,
                unchanged.getRetryStrategy()
        );

        assertEquals(
                15,
                unchanged.getRetryDelaySeconds()
        );

        assertEquals(
                120,
                unchanged.getRetryMaxDelaySeconds()
        );

        assertEquals(
                25,
                unchanged.getRetryJitterPercent()
        );

        assertEquals(
                2,
                unchanged.getMaxRetries()
        );

        retrieve(owner, unchanged)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.retryStrategy")
                        .value("EXPONENTIAL"))
                .andExpect(jsonPath("$.retryDelaySeconds")
                        .value(15))
                .andExpect(jsonPath("$.retryMaxDelaySeconds")
                        .value(120))
                .andExpect(jsonPath("$.retryJitterPercent")
                        .value(25))
                .andExpect(jsonPath("$.maxRetries")
                        .value(2));
    }

}
