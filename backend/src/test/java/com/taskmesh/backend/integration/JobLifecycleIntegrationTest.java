package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;

import com.taskmesh.backend.security.JwtService;

import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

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
class JobLifecycleIntegrationTest {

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

        user.setFullName("Lifecycle Test User");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(role);
        user.setEnabled(true);

        return userRepository.saveAndFlush(user);
    }

    private Job createJob(
            AppUser owner,
            JobStatus status
    ) {

        Job job = new Job();

        job.setCreatedBy(owner.getId());
        job.setName("Lifecycle Test Job");
        job.setDescription("Job lifecycle verification");
        job.setJobType(JobType.SIMULATION);
        job.setStatus(status);
        job.setPriority(JobPriority.NORMAL);
        job.setPayload(Map.of("durationMs", 500));
        job.setTimeoutSeconds(300);
        job.setMaxRetries(3);
        job.setRetryDelaySeconds(10);

        return jobRepository.saveAndFlush(job);
    }

    private String token(AppUser user) {

        return jwtService
                .issueAccessToken(user)
                .getTokenValue();
    }

    private ResultActions transition(
            AppUser actor,
            Long jobId,
            String action,
            long version
    ) throws Exception {

        return mockMvc.perform(
                post("/api/jobs/{id}/" + action, jobId)
                        .header(
                                "Authorization",
                                "Bearer " + token(actor)
                        )
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(
                                """
                                {
                                    "expectedVersion": %d
                                }
                                """.formatted(version)
                        )
        );
    }

    private long auditCount(Long jobId) {

        entityManager.flush();

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'JOB'
                  AND resource_id = ?
                """,
                Long.class,
                jobId.toString()
        );
    }

    @ParameterizedTest(
            name = "{0} + {1} -> {2}"
    )
    @CsvSource({
            "DRAFT, activate, ACTIVE",
            "DRAFT, pause, DRAFT",
            "DRAFT, resume, DRAFT",
            "DRAFT, archive, ARCHIVED",

            "ACTIVE, activate, ACTIVE",
            "ACTIVE, pause, PAUSED",
            "ACTIVE, resume, ACTIVE",
            "ACTIVE, archive, ARCHIVED",

            "PAUSED, activate, PAUSED",
            "PAUSED, pause, PAUSED",
            "PAUSED, resume, ACTIVE",
            "PAUSED, archive, ARCHIVED",

            "ARCHIVED, activate, ARCHIVED",
            "ARCHIVED, pause, ARCHIVED",
            "ARCHIVED, resume, ARCHIVED",
            "ARCHIVED, archive, ARCHIVED"
    })
    void shouldEnforceLifecycleStateMachine(
            JobStatus initialStatus,
            String action,
            JobStatus expectedStatus
    ) throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);

        Job job = createJob(operator, initialStatus);

        Long jobId = job.getId();

        long version = job.getVersion();

        boolean allowed =
                initialStatus != expectedStatus;

        ResultActions result = transition(
                operator,
                jobId,
                action,
                version
        );

        if (allowed) {

            result
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.status")
                            .value(expectedStatus.name()))
                    .andExpect(jsonPath("$.version")
                            .value(version + 1));

            assertEquals(1L, auditCount(jobId));

            String expectedAuditAction =
                    switch (action) {

                        case "activate" -> "JOB_ACTIVATED";

                        case "pause" -> "JOB_PAUSED";

                        case "resume" -> "JOB_RESUMED";

                        case "archive" -> "JOB_ARCHIVED";

                        default -> throw new IllegalArgumentException(
                                action
                        );
                    };

            Long matchingAudit = jdbcTemplate.queryForObject(
                    """
                    SELECT COUNT(*)
                    FROM audit_logs
                    WHERE resource_type = 'JOB'
                      AND resource_id = ?
                      AND actor_user_id = ?
                      AND action = ?
                      AND outcome = 'SUCCESS'
                      AND previous_state ->> 'status' = ?
                      AND new_state ->> 'status' = ?
                    """,
                    Long.class,
                    jobId.toString(),
                    operator.getId(),
                    expectedAuditAction,
                    initialStatus.name(),
                    expectedStatus.name()
            );

            assertEquals(1L, matchingAudit);

        } else {

            result
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.errorCode")
                            .value("INVALID_JOB_TRANSITION"));

            assertEquals(0L, auditCount(jobId));
        }

        entityManager.flush();
        entityManager.clear();

        Job persisted = jobRepository
                .findById(jobId)
                .orElseThrow();

        assertEquals(
                expectedStatus,
                persisted.getStatus()
        );

        assertEquals(
                version + (allowed ? 1 : 0),
                persisted.getVersion()
        );
    }

    @Test
    void shouldAllowAdministratorToManageOtherUsersJob()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);
        AppUser admin = createUser(UserRole.ADMIN);

        Job job = createJob(owner, JobStatus.DRAFT);

        transition(
                admin,
                job.getId(),
                "activate",
                job.getVersion()
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.createdBy")
                        .value(owner.getId()));
    }

    @Test
    void shouldHideJobFromNonOwningOperator()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);
        AppUser other = createUser(UserRole.OPERATOR);

        Job job = createJob(owner, JobStatus.DRAFT);

        transition(
                other,
                job.getId(),
                "activate",
                job.getVersion()
        )
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.errorCode")
                        .value("JOB_NOT_FOUND"));

        assertEquals(0L, auditCount(job.getId()));
    }

    @Test
    void shouldRejectViewerLifecycleActions()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);

        Job job = createJob(owner, JobStatus.DRAFT);

        owner.setRole(UserRole.VIEWER);

        userRepository.saveAndFlush(owner);

        for (String action : new String[]{
                "activate", "pause", "resume", "archive"
        }) {

            transition(
                    owner,
                    job.getId(),
                    action,
                    job.getVersion()
            ).andExpect(status().isForbidden());
        }

        assertEquals(0L, auditCount(job.getId()));

        assertEquals(
                JobStatus.DRAFT,
                job.getStatus()
        );
    }

    @Test
    void shouldRejectUnauthenticatedLifecycleRequests()
            throws Exception {

        mockMvc.perform(
                post("/api/jobs/1/activate")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"expectedVersion": 0}
                                """)
        ).andExpect(status().isUnauthorized());
    }

    @Test
    void shouldRejectStaleLifecycleVersion()
            throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);

        Job job = createJob(operator, JobStatus.DRAFT);

        transition(
                operator,
                job.getId(),
                "activate",
                job.getVersion() + 1
        )
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode")
                        .value("JOB_VERSION_CONFLICT"));

        assertEquals(JobStatus.DRAFT, job.getStatus());

        assertEquals(0L, auditCount(job.getId()));
    }

    @Test
    void shouldRejectLifecycleActionForUnknownJob()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);

        transition(
                admin,
                Long.MAX_VALUE,
                "activate",
                0
        )
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.errorCode")
                        .value("JOB_NOT_FOUND"));
    }

    @Test
    void shouldCompleteEntireJobLifecycle()
            throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);

        Job job = createJob(operator, JobStatus.DRAFT);

        Long jobId = job.getId();

        long version = job.getVersion();

        transition(
                operator, jobId, "activate", version
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"));

        transition(
                operator, jobId, "pause", version + 1
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PAUSED"));

        transition(
                operator, jobId, "resume", version + 2
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"));

        transition(
                operator, jobId, "archive", version + 3
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ARCHIVED"))
                .andExpect(jsonPath("$.version").value(version + 4));

        assertEquals(4L, auditCount(jobId));

        entityManager.clear();

        Job archived = jobRepository
                .findById(jobId)
                .orElseThrow();

        assertEquals(
                JobStatus.ARCHIVED,
                archived.getStatus()
        );
    }
}
