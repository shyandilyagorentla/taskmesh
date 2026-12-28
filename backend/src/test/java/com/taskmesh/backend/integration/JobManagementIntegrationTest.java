package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;

import com.taskmesh.backend.security.JwtService;

import com.taskmesh.common.domain.*;

import com.jayway.jsonpath.JsonPath;

import jakarta.persistence.EntityManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.context.WebApplicationContext;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class JobManagementIntegrationTest {

    @Autowired
    private WebApplicationContext applicationContext;

    @Autowired
    private AppUserRepository userRepository;

    @Autowired
    private JobRepository jobRepository;

    @Autowired
    private JwtService jwtService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private EntityManager entityManager;

    private MockMvc mockMvc;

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
    }

    private AppUser createUser(UserRole role) {

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName("Job Management Test User");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(role);
        user.setEnabled(true);

        return userRepository.saveAndFlush(user);
    }

    private String token(AppUser user) {

        return jwtService
                .issueAccessToken(user)
                .getTokenValue();
    }

    private String configuration(String name) {

        return """
                {
                    "name": "%s",
                    "description": "Integration test job",
                    "jobType": "SIMULATION",
                    "priority": "HIGH",
                    "payload": {
                        "durationMs": 500
                    },
                    "timeoutSeconds": 300,
                    "maxRetries": 3,
                    "retryDelaySeconds": 10
                }
                """.formatted(name);
    }

    private Job createStoredJob(AppUser owner) {

        Job job = new Job();

        job.setCreatedBy(owner.getId());
        job.setName("Existing Job");
        job.setDescription("Stored test job");
        job.setJobType(JobType.SIMULATION);
        job.setStatus(JobStatus.DRAFT);
        job.setPriority(JobPriority.NORMAL);
        job.setPayload(Map.of("durationMs", 500));
        job.setTimeoutSeconds(300);
        job.setMaxRetries(3);
        job.setRetryDelaySeconds(10);

        return jobRepository.saveAndFlush(job);
    }

    private ResultActions create(
            AppUser actor,
            String body
    ) throws Exception {

        return mockMvc.perform(
                post("/api/jobs")
                        .header(
                                "Authorization",
                                "Bearer " + token(actor)
                        )
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body)
        );
    }

    private ResultActions retrieve(
            AppUser actor,
            Long jobId
    ) throws Exception {

        return mockMvc.perform(
                get("/api/jobs/{id}", jobId)
                        .header(
                                "Authorization",
                                "Bearer " + token(actor)
                        )
        );
    }

    private ResultActions update(
            AppUser actor,
            Long jobId,
            long version,
            String name
    ) throws Exception {

        String body = """
                {
                    "configuration": %s,
                    "expectedVersion": %d
                }
                """.formatted(
                        configuration(name),
                        version
                );

        return mockMvc.perform(
                put("/api/jobs/{id}", jobId)
                        .header(
                                "Authorization",
                                "Bearer " + token(actor)
                        )
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body)
        );
    }

    @Test
    void shouldAllowOperatorToCreateDraftJob()
            throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);

        String response = create(
                operator,
                configuration("Operator Job")
        )
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("Operator Job"))
                .andExpect(jsonPath("$.status").value("DRAFT"))
                .andExpect(jsonPath("$.priority").value("HIGH"))
                .andExpect(jsonPath("$.createdBy").value(operator.getId()))
                .andExpect(jsonPath("$.version").value(0))
                .andReturn()
                .getResponse()
                .getContentAsString();

        Number jobId = JsonPath.read(response, "$.id");

        Job stored = jobRepository
                .findById(jobId.longValue())
                .orElseThrow();

        assertEquals(
                operator.getId(),
                stored.getCreatedBy()
        );

        assertEquals(JobStatus.DRAFT, stored.getStatus());

        assertEquals(
                500,
                ((Number) stored.getPayload()
                        .get("durationMs")).intValue()
        );
    }

    @Test
    void shouldAllowAdministratorToCreateJob()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);

        create(admin, configuration("Administrator Job"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.createdBy").value(admin.getId()));
    }

    @Test
    void shouldRejectViewerJobCreation()
            throws Exception {

        AppUser viewer = createUser(UserRole.VIEWER);

        create(viewer, configuration("Forbidden Job"))
                .andExpect(status().isForbidden());
    }

    @Test
    void shouldRejectUnauthenticatedCreation()
            throws Exception {

        mockMvc.perform(
                post("/api/jobs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(configuration("Anonymous Job"))
        ).andExpect(status().isUnauthorized());
    }

    @Test
    void shouldAllowOwnerToRetrieveJob()
            throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);

        Job job = createStoredJob(operator);

        retrieve(operator, job.getId())
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("Existing Job"))
                .andExpect(jsonPath("$.status").value("DRAFT"));
    }

    @Test
    void shouldAllowViewerToReadOwnedJob()
            throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);

        Job job = createStoredJob(operator);

        operator.setRole(UserRole.VIEWER);

        userRepository.saveAndFlush(operator);

        retrieve(operator, job.getId())
                .andExpect(status().isOk());

        update(
                operator,
                job.getId(),
                job.getVersion(),
                "Unauthorized Update"
        ).andExpect(status().isForbidden());
    }

    @Test
    void shouldHideOtherUsersJobs()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);
        AppUser other = createUser(UserRole.OPERATOR);

        Job job = createStoredJob(owner);

        retrieve(other, job.getId())
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.errorCode").value("JOB_NOT_FOUND"));

        update(
                other,
                job.getId(),
                job.getVersion(),
                "Forbidden Update"
        ).andExpect(status().isNotFound());
    }

    @Test
    void shouldAllowAdministratorToManageOtherUsersJob()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);
        AppUser admin = createUser(UserRole.ADMIN);

        Job job = createStoredJob(owner);

        retrieve(admin, job.getId())
                .andExpect(status().isOk());

        update(
                admin,
                job.getId(),
                job.getVersion(),
                "Administrator Updated Job"
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("Administrator Updated Job"))
                .andExpect(jsonPath("$.createdBy").value(owner.getId()));
    }

    @Test
    void shouldUpdateOwnedJobAndIncrementVersion()
            throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);

        Job job = createStoredJob(operator);

        long previousVersion = job.getVersion();

        update(
                operator,
                job.getId(),
                previousVersion,
                "Updated Simulation"
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("Updated Simulation"))
                .andExpect(jsonPath("$.priority").value("HIGH"))
                .andExpect(jsonPath("$.version").value(previousVersion + 1));

        assertEquals(
                "Updated Simulation",
                jobRepository.findById(job.getId())
                        .orElseThrow()
                        .getName()
        );
    }

    @Test
    void shouldRejectStaleVersion()
            throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);

        Job job = createStoredJob(operator);

        update(
                operator,
                job.getId(),
                job.getVersion() + 1,
                "Stale Update"
        )
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode")
                        .value("JOB_VERSION_CONFLICT"));
    }

    @Test
    void shouldRejectActiveJobConfigurationUpdate()
            throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);

        Job job = createStoredJob(operator);

        job.setStatus(JobStatus.ACTIVE);
        jobRepository.saveAndFlush(job);

        update(
                operator,
                job.getId(),
                job.getVersion(),
                "Invalid Active Update"
        )
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_JOB_TRANSITION"));
    }

    @Test
    void shouldAllowPausedJobConfigurationUpdate()
            throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);

        Job job = createStoredJob(operator);

        job.setStatus(JobStatus.PAUSED);
        jobRepository.saveAndFlush(job);

        update(
                operator,
                job.getId(),
                job.getVersion(),
                "Updated Paused Job"
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PAUSED"));
    }

    @Test
    void shouldRejectOversizedJobPayload()
            throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);

        String body = configuration("Oversized Payload")
                .replace(
                        "\"durationMs\": 500",
                        "\"data\": \"" + "x".repeat(66000) + "\""
                );

        create(operator, body)
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode")
                        .value("JOB_PAYLOAD_TOO_LARGE"));
    }

    @Test
    void shouldPersistCreationAndUpdateAuditRecords()
            throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);

        String response = create(
                operator,
                configuration("Audited Job")
        )
                .andExpect(status().isCreated())
                .andReturn()
                .getResponse()
                .getContentAsString();

        Number id = JsonPath.read(response, "$.id");

        update(
                operator,
                id.longValue(),
                0,
                "Updated Audited Job"
        ).andExpect(status().isOk());

        entityManager.flush();

        Long createdCount = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE action = 'JOB_CREATED'
                  AND outcome = 'SUCCESS'
                  AND actor_user_id = ?
                  AND resource_id = ?
                """,
                Long.class,
                operator.getId(),
                id.toString()
        );

        Long updatedCount = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE action = 'JOB_UPDATED'
                  AND outcome = 'SUCCESS'
                  AND actor_user_id = ?
                  AND resource_id = ?
                  AND previous_state ->> 'version' = '0'
                  AND new_state ->> 'version' = '1'
                  AND NOT (new_state ? 'payload')
                """.replace(
                        "new_state ? 'payload'",
                        "jsonb_exists(new_state, 'payload')"
                ),
                Long.class,
                operator.getId(),
                id.toString()
        );

        assertEquals(1L, createdCount);
        assertEquals(1L, updatedCount);
    }


    private String retryConfiguration(
            String name,
            String strategy,
            int maximumDelay,
            int jitter
    ) {

        String original =
                configuration(name).stripTrailing();

        return original.substring(
                0,
                original.length() - 1
        ) + """
                ,
                "retryStrategy": "%s",
                "retryMaxDelaySeconds": %d,
                "retryJitterPercent": %d
                }
                """.formatted(
                        strategy,
                        maximumDelay,
                        jitter
                );
    }

    @Test
    void shouldCreateJobWithExponentialRetryPolicy()
            throws Exception {

        AppUser operator = createUser(
                UserRole.OPERATOR
        );

        String response = create(
                operator,
                retryConfiguration(
                        "Exponential Retry Job",
                        "EXPONENTIAL",
                        120,
                        25
                )
        )
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.retryStrategy")
                        .value("EXPONENTIAL"))
                .andExpect(jsonPath("$.retryMaxDelaySeconds")
                        .value(120))
                .andExpect(jsonPath("$.retryJitterPercent")
                        .value(25))
                .andExpect(jsonPath("$.retryDelaySeconds")
                        .value(10))
                .andReturn()
                .getResponse()
                .getContentAsString();

        Number id = JsonPath.read(response, "$.id");

        entityManager.flush();
        entityManager.clear();

        Job stored = jobRepository
                .findById(id.longValue())
                .orElseThrow();

        assertEquals(
                RetryStrategy.EXPONENTIAL,
                stored.getRetryStrategy()
        );

        assertEquals(
                120,
                stored.getRetryMaxDelaySeconds()
        );

        assertEquals(
                25,
                stored.getRetryJitterPercent()
        );

        retrieve(operator, stored.getId())
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.retryStrategy")
                        .value("EXPONENTIAL"))
                .andExpect(jsonPath("$.retryMaxDelaySeconds")
                        .value(120))
                .andExpect(jsonPath("$.retryJitterPercent")
                        .value(25));
    }

    @Test
    void shouldPreserveLegacyRetryPolicyDefaults()
            throws Exception {

        AppUser operator = createUser(
                UserRole.OPERATOR
        );

        String response = create(
                operator,
                configuration("Legacy Retry Job")
        )
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.retryStrategy")
                        .value("FIXED"))
                .andExpect(jsonPath("$.retryMaxDelaySeconds")
                        .value(3600))
                .andExpect(jsonPath("$.retryJitterPercent")
                        .value(0))
                .andReturn()
                .getResponse()
                .getContentAsString();

        Number id = JsonPath.read(response, "$.id");

        entityManager.flush();
        entityManager.clear();

        Job stored = jobRepository
                .findById(id.longValue())
                .orElseThrow();

        assertEquals(
                RetryStrategy.FIXED,
                stored.getRetryStrategy()
        );

        assertEquals(
                3600,
                stored.getRetryMaxDelaySeconds()
        );

        assertEquals(
                0,
                stored.getRetryJitterPercent()
        );
    }

    @Test
    void shouldPreserveOmittedRetryFieldsDuringUpdate()
            throws Exception {

        AppUser operator = createUser(
                UserRole.OPERATOR
        );

        Job job = createStoredJob(operator);

        job.setRetryStrategy(
                RetryStrategy.EXPONENTIAL
        );

        job.setRetryMaxDelaySeconds(120);
        job.setRetryJitterPercent(25);

        job = jobRepository.saveAndFlush(job);

        Long jobId = job.getId();

        update(
                operator,
                jobId,
                job.getVersion(),
                "Updated Exponential Job"
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.retryStrategy")
                        .value("EXPONENTIAL"))
                .andExpect(jsonPath("$.retryMaxDelaySeconds")
                        .value(120))
                .andExpect(jsonPath("$.retryJitterPercent")
                        .value(25));

        entityManager.flush();
        entityManager.clear();

        Job stored = jobRepository
                .findById(jobId)
                .orElseThrow();

        assertEquals(
                RetryStrategy.EXPONENTIAL,
                stored.getRetryStrategy()
        );

        assertEquals(
                120,
                stored.getRetryMaxDelaySeconds()
        );

        assertEquals(
                25,
                stored.getRetryJitterPercent()
        );
    }

    @Test
    void shouldUpdateAndAuditRetryPolicy()
            throws Exception {

        AppUser operator = createUser(
                UserRole.OPERATOR
        );

        String response = create(
                operator,
                configuration("Audited Retry Job")
        )
                .andExpect(status().isCreated())
                .andReturn()
                .getResponse()
                .getContentAsString();

        Number id = JsonPath.read(response, "$.id");

        Long jobId = id.longValue();

        Job job = jobRepository
                .findById(jobId)
                .orElseThrow();

        long previousVersion = job.getVersion();

        String body = """
                {
                    "configuration": %s,
                    "expectedVersion": %d
                }
                """.formatted(
                        retryConfiguration(
                                "Audited Retry Job",
                                "EXPONENTIAL",
                                300,
                                50
                        ),
                        previousVersion
                );

        mockMvc.perform(
                put("/api/jobs/{id}", jobId)
                        .header(
                                "Authorization",
                                "Bearer " + token(operator)
                        )
                        .contentType(
                                MediaType.APPLICATION_JSON
                        )
                        .content(body)
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.retryStrategy")
                        .value("EXPONENTIAL"))
                .andExpect(jsonPath("$.retryMaxDelaySeconds")
                        .value(300))
                .andExpect(jsonPath("$.retryJitterPercent")
                        .value(50))
                .andExpect(jsonPath("$.version")
                        .value(previousVersion + 1));

        entityManager.flush();
        entityManager.clear();

        Job stored = jobRepository
                .findById(jobId)
                .orElseThrow();

        assertEquals(
                RetryStrategy.EXPONENTIAL,
                stored.getRetryStrategy()
        );

        assertEquals(
                300,
                stored.getRetryMaxDelaySeconds()
        );

        assertEquals(
                50,
                stored.getRetryJitterPercent()
        );

        Long auditCount = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)

                FROM audit_logs

                WHERE resource_type = 'JOB'

                  AND resource_id = ?

                  AND action = 'JOB_UPDATED'

                  AND outcome = 'SUCCESS'

                  AND previous_state ->> 'retryStrategy'
                      = 'FIXED'

                  AND new_state ->> 'retryStrategy'
                      = 'EXPONENTIAL'

                  AND new_state ->> 'retryMaxDelaySeconds'
                      = '300'

                  AND new_state ->> 'retryJitterPercent'
                      = '50'
                """,
                Long.class,
                jobId.toString()
        );

        assertEquals(1L, auditCount);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "EXPONENTIAL, 5, 0",
        "EXPONENTIAL, 3601, 0",
        "EXPONENTIAL, 60, -1",
        "EXPONENTIAL, 60, 51",
        "FIXED, 60, 25",
        "UNKNOWN, 60, 0"
    })
    void shouldRejectInvalidRetryPolicyThroughRest(
            String strategy,
            int maximumDelay,
            int jitter
    ) throws Exception {

        AppUser operator = createUser(
                UserRole.OPERATOR
        );

        String name =
                "Invalid Retry " + UUID.randomUUID();

        create(
                operator,
                retryConfiguration(
                        name,
                        strategy,
                        maximumDelay,
                        jitter
                )
        ).andExpect(status().isBadRequest());

        Long count = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM jobs
                WHERE created_by = ?
                  AND name = ?
                """,
                Long.class,
                operator.getId(),
                name
        );

        assertEquals(0L, count);
    }


    @Test
    void shouldPreserveJobConfigurationWithoutCopyingRawContentIntoAudit()
            throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);

        String hidden =
                "synthetic-job-content-909-" + UUID.randomUUID();

        String body = configuration("Audit Protection Job")
                .replace(
                        "Integration test job",
                        hidden
                );

        String response = create(operator, body)
                .andExpect(status().isCreated())
                .andReturn()
                .getResponse()
                .getContentAsString();

        Number id = JsonPath.read(response, "$.id");

        entityManager.flush();
        entityManager.clear();

        Job stored = jobRepository.findById(
                id.longValue()
        ).orElseThrow();

        assertEquals(hidden, stored.getDescription());

        assertEquals(
                500,
                ((Number) stored.getPayload()
                        .get("durationMs")).intValue()
        );

        assertEquals(
                1L,
                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE actor_user_id = ?
                          AND resource_type = 'JOB'
                          AND resource_id = ?
                          AND action = 'JOB_CREATED'
                          AND outcome = 'SUCCESS'
                          AND previous_state IS NULL
                          AND new_state ->> 'status' = 'DRAFT'
                          AND new_state ->> 'jobType' = 'SIMULATION'
                          AND new_state ->> 'version' = '0'
                          AND new_state ->> 'timeoutSeconds' = '300'
                          AND NOT jsonb_exists(new_state, 'payload')
                          AND NOT jsonb_exists(new_state, 'description')
                        """,
                        Long.class,
                        operator.getId(),
                        id.toString()
                )
        );

        String auditRow = jdbcTemplate.queryForObject(
                """
                SELECT to_jsonb(a)::text
                FROM audit_logs a
                WHERE actor_user_id = ?
                  AND resource_type = 'JOB'
                  AND resource_id = ?
                  AND action = 'JOB_CREATED'
                """,
                String.class,
                operator.getId(),
                id.toString()
        );

        assertNotNull(auditRow);

        assertFalse(
                auditRow.contains(hidden),
                "Raw job description reached the audit record"
        );
    }
}
