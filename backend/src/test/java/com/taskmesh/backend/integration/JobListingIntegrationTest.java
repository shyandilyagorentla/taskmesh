package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;
import com.taskmesh.backend.security.JwtService;

import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.context.WebApplicationContext;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class JobListingIntegrationTest {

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

        user.setFullName("Job Listing Test User");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(role);
        user.setEnabled(true);

        return userRepository.saveAndFlush(user);
    }

    private Job createJob(
            AppUser owner,
            String name,
            JobStatus status,
            JobType type,
            JobPriority priority
    ) {

        Job job = new Job();

        job.setCreatedBy(owner.getId());
        job.setName(name);
        job.setDescription("Job listing integration test");
        job.setStatus(status);
        job.setJobType(type);
        job.setPriority(priority);
        job.setPayload(Map.of("durationMs", 500));
        job.setTimeoutSeconds(300);
        job.setMaxRetries(3);
        job.setRetryDelaySeconds(10);

        return jobRepository.saveAndFlush(job);
    }

    private Job createJob(AppUser owner, String name) {

        return createJob(
                owner,
                name,
                JobStatus.DRAFT,
                JobType.SIMULATION,
                JobPriority.NORMAL
        );
    }

    private MockHttpServletRequestBuilder listing(
            AppUser actor
    ) {

        String token = jwtService
                .issueAccessToken(actor)
                .getTokenValue();

        return get("/api/jobs")
                .header("Authorization", "Bearer " + token);
    }

    private ResultActions list(
            AppUser actor,
            String... parameters
    ) throws Exception {

        assertEquals(0, parameters.length % 2);

        var request = listing(actor);

        for (int i = 0; i < parameters.length; i += 2) {

            request.param(
                    parameters[i],
                    parameters[i + 1]
            );
        }

        return mockMvc.perform(request);
    }

    @Test
    void shouldAllowAdministratorToListAllJobs()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);
        AppUser operator = createUser(UserRole.OPERATOR);

        createJob(admin, "Administrator Job");
        createJob(operator, "Operator Job");

        list(admin)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(2))
                .andExpect(jsonPath("$.totalElements").value(2));
    }

    @Test
    void shouldRestrictOperatorToOwnedJobs()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);
        AppUser other = createUser(UserRole.OPERATOR);

        Job own = createJob(owner, "Owned Job");

        createJob(other, "Hidden Job");

        list(owner)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.content[0].id")
                        .value(own.getId()));
    }

    @Test
    void shouldRestrictViewerToPreviouslyOwnedJobs()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);
        AppUser other = createUser(UserRole.OPERATOR);

        Job own = createJob(owner, "Previously Owned Job");

        createJob(other, "Other User Job");

        owner.setRole(UserRole.VIEWER);
        userRepository.saveAndFlush(owner);

        list(owner)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.content[0].id")
                        .value(own.getId()));
    }

    @Test
    void shouldCombineAllJobFilters()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);

        Job matching = createJob(
                owner,
                "Daily Simulation",
                JobStatus.ACTIVE,
                JobType.SIMULATION,
                JobPriority.HIGH
        );

        createJob(
                owner,
                "Daily Simulation Draft",
                JobStatus.DRAFT,
                JobType.SIMULATION,
                JobPriority.HIGH
        );

        createJob(
                owner,
                "Daily Report",
                JobStatus.ACTIVE,
                JobType.REPORT_GENERATION,
                JobPriority.HIGH
        );

        createJob(
                owner,
                "Daily Simulation Low",
                JobStatus.ACTIVE,
                JobType.SIMULATION,
                JobPriority.LOW
        );

        createJob(
                owner,
                "Weekly Simulation",
                JobStatus.ACTIVE,
                JobType.SIMULATION,
                JobPriority.HIGH
        );

        AppUser other = createUser(UserRole.OPERATOR);

        createJob(
                other,
                "Daily Simulation Hidden",
                JobStatus.ACTIVE,
                JobType.SIMULATION,
                JobPriority.HIGH
        );

        list(
                owner,
                "search", "daily",
                "status", "ACTIVE",
                "jobType", "SIMULATION",
                "priority", "HIGH"
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.content[0].id")
                        .value(matching.getId()));
    }

    @Test
    void shouldPerformCaseInsensitiveSearch()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);

        Job matching = createJob(
                owner,
                "Daily REPORT Processing"
        );

        createJob(owner, "Simulation");

        list(owner, "search", "  report  ")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.content[0].id")
                        .value(matching.getId()));
    }

    @Test
    void shouldTreatSearchWildcardsAsLiteralCharacters()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);

        Job matching = createJob(
                owner,
                "Literal%_\\Job"
        );

        createJob(owner, "LiteralABJob");

        list(owner, "search", "%_\\")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.content[0].id")
                        .value(matching.getId()));
    }

    @Test
    void shouldAllowAdministratorToFilterByOwner()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);
        AppUser owner = createUser(UserRole.OPERATOR);

        Job owned = createJob(owner, "Owned Job");

        createJob(admin, "Admin Job");

        list(
                admin,
                "createdBy", owner.getId().toString()
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalElements").value(1))
                .andExpect(jsonPath("$.content[0].id")
                        .value(owned.getId()));
    }

    @Test
    void shouldRejectNonAdministratorOwnerFilter()
            throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);
        AppUser viewer = createUser(UserRole.VIEWER);

        list(
                operator,
                "createdBy", viewer.getId().toString()
        ).andExpect(status().isForbidden());

        list(
                viewer,
                "createdBy", operator.getId().toString()
        ).andExpect(status().isForbidden());
    }

    @Test
    void shouldReturnCorrectPaginationMetadata()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);

        for (int index = 0; index < 5; index++) {
            createJob(owner, "Job " + index);
        }

        list(
                owner,
                "page", "1",
                "size", "2",
                "sortBy", "id",
                "direction", "ASC"
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(2))
                .andExpect(jsonPath("$.content[0].name").value("Job 2"))
                .andExpect(jsonPath("$.content[1].name").value("Job 3"))
                .andExpect(jsonPath("$.page").value(1))
                .andExpect(jsonPath("$.size").value(2))
                .andExpect(jsonPath("$.totalElements").value(5))
                .andExpect(jsonPath("$.totalPages").value(3))
                .andExpect(jsonPath("$.first").value(false))
                .andExpect(jsonPath("$.last").value(false));
    }

    @Test
    void shouldSortByNameWithStableSecondaryOrdering()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);

        Job first = createJob(owner, "Alpha");
        Job second = createJob(owner, "Alpha");

        createJob(owner, "Zulu");

        list(
                owner,
                "sortBy", "name",
                "direction", "ASC"
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content[0].id")
                        .value(first.getId()))
                .andExpect(jsonPath("$.content[1].id")
                        .value(second.getId()))
                .andExpect(jsonPath("$.content[2].name")
                        .value("Zulu"));
    }

    @Test
    void shouldSortNewestJobsFirstByDefault()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);

        Job first = createJob(owner, "First");
        Job second = createJob(owner, "Second");

        list(owner)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content[0].id")
                        .value(second.getId()))
                .andExpect(jsonPath("$.content[1].id")
                        .value(first.getId()))
                .andExpect(jsonPath("$.size").value(20));
    }

    @Test
    void shouldRejectInvalidPaginationParameters()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);

        list(owner, "page", "-1")
                .andExpect(status().isBadRequest());

        list(owner, "page", "100001")
                .andExpect(status().isBadRequest());

        list(owner, "size", "0")
                .andExpect(status().isBadRequest());

        list(owner, "size", "101")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_JOB_QUERY"));
    }

    @Test
    void shouldRejectUnsupportedSortFieldsAndDirection()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);

        list(owner, "sortBy", "payload")
                .andExpect(status().isBadRequest());

        list(owner, "sortBy", "name; DROP TABLE jobs")
                .andExpect(status().isBadRequest());

        list(owner, "direction", "INVALID")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_JOB_QUERY"));
    }

    @Test
    void shouldRejectInvalidFilterParameterTypes()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);

        list(owner, "status", "UNKNOWN")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_JOB_QUERY"));

        list(owner, "jobType", "UNKNOWN")
                .andExpect(status().isBadRequest());

        list(owner, "priority", "UNKNOWN")
                .andExpect(status().isBadRequest());

        list(owner, "createdBy", "not-a-number")
                .andExpect(status().isBadRequest());
    }

    @Test
    void shouldRejectOversizedSearchAndInvalidOwnerId()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);

        list(admin, "search", "x".repeat(151))
                .andExpect(status().isBadRequest());

        list(admin, "createdBy", "0")
                .andExpect(status().isBadRequest());

        list(admin, "createdBy", "-1")
                .andExpect(status().isBadRequest());
    }

    @Test
    void shouldRejectUnauthenticatedListing()
            throws Exception {

        mockMvc.perform(
                get("/api/jobs")
        ).andExpect(status().isUnauthorized());
    }

    @Test
    void shouldReturnEmptyResultsWithoutLeakingOtherJobs()
            throws Exception {

        AppUser owner = createUser(UserRole.OPERATOR);
        AppUser other = createUser(UserRole.OPERATOR);

        createJob(other, "Hidden Job");

        list(owner)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(0))
                .andExpect(jsonPath("$.totalElements").value(0))
                .andExpect(jsonPath("$.totalPages").value(0));

        createJob(owner, "Owned Job");

        list(owner, "page", "5", "size", "1")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(0))
                .andExpect(jsonPath("$.totalElements").value(1));
    }

    @Test
    void shouldNotGenerateMutationAuditsForReadOnlyListing()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);

        createJob(admin, "Read Only Job");

        Long before = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM audit_logs",
                Long.class
        );

        list(admin).andExpect(status().isOk());

        Long after = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM audit_logs",
                Long.class
        );

        assertEquals(before, after);
    }
}
