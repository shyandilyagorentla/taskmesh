package com.taskmesh.backend.workflow;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;

import com.taskmesh.backend.security.JwtService;

import com.taskmesh.common.domain.JobStatus;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.UserRole;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.http.HttpMethod;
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
class DependencyApiIntegrationTest {

    @Autowired
    private WebApplicationContext applicationContext;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JobRepository jobs;

    @Autowired
    private JwtService jwtService;

    @Autowired
    private JdbcTemplate jdbc;

    private MockMvc mvc;

    private AppUser operator;

    private AppUser otherOperator;

    private AppUser administrator;

    private AppUser viewer;

    private Job a;

    private Job b;

    private Job c;

    @BeforeEach
    void prepare() {

        assertEquals(
                "taskmesh_test",

                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        mvc = MockMvcBuilders
                .webAppContextSetup(applicationContext)
                .apply(springSecurity())
                .build();

        operator = user(UserRole.OPERATOR);

        otherOperator = user(UserRole.OPERATOR);

        administrator = user(UserRole.ADMIN);

        viewer = user(UserRole.VIEWER);

        a = job(operator);

        b = job(operator);

        c = job(operator);
    }

    private AppUser user(UserRole role) {

        AppUser user = new AppUser();

        user.setEmail(
                "phase13-api-" + UUID.randomUUID()
                        + "@taskmesh.test"
        );

        user.setFullName("Dependency API Test");

        user.setPasswordHash("test-only-password-hash");

        user.setRole(role);

        user.setEnabled(true);

        return users.saveAndFlush(user);
    }

    private Job job(AppUser owner) {

        Job job = new Job();

        job.setCreatedBy(owner.getId());

        job.setName(
                "phase13-api-" + UUID.randomUUID()
        );

        job.setJobType(JobType.SIMULATION);

        job.setStatus(JobStatus.ACTIVE);

        job.setPayload(
                Map.of("durationMs", 100)
        );

        return jobs.saveAndFlush(job);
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

        return mvc.perform(request);
    }

    private static String createBody(
            Job dependent,
            Job prerequisite
    ) {

        return """
                {
                  "jobId": %d,
                  "dependsOnJobId": %d,
                  "dependencyType": "ON_SUCCESS",
                  "enabled": true
                }
                """.formatted(
                dependent.getId(),
                prerequisite.getId()
        );
    }

    private static String updateBody(
            long version,
            String type,
            boolean enabled
    ) {

        return """
                {
                  "expectedVersion": %d,
                  "dependencyType": "%s",
                  "enabled": %b
                }
                """.formatted(
                version,
                type,
                enabled
        );
    }

    private long create(
            AppUser actor,
            Job dependent,
            Job prerequisite
    ) throws Exception {

        call(
                actor,
                HttpMethod.POST,
                "/api/dependencies",
                createBody(
                        dependent,
                        prerequisite
                )
        ).andExpect(status().isCreated());

        return jdbc.queryForObject(
                """
                SELECT id

                FROM job_dependencies

                WHERE job_id = ?

                  AND depends_on_job_id = ?
                """,
                Long.class,
                dependent.getId(),
                prerequisite.getId()
        );
    }

    private long auditCount(long dependencyId) {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)

                FROM audit_logs

                WHERE resource_type = 'DEPENDENCY'

                  AND resource_id = ?
                """,
                Long.class,
                Long.toString(dependencyId)
        );
    }

    @Test
    void shouldCreateRetrieveAndAuditDependency()
            throws Exception {

        var result = call(
                operator,
                HttpMethod.POST,
                "/api/dependencies",
                createBody(b, a)
        )
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.jobId").value(b.getId()))
                .andExpect(jsonPath("$.dependsOnJobId").value(a.getId()))
                .andExpect(jsonPath("$.version").value(0))
                .andExpect(jsonPath("$.enabled").value(true))
                .andReturn();

        long id = jdbc.queryForObject(
                """
                SELECT id
                FROM job_dependencies
                WHERE job_id = ?
                  AND depends_on_job_id = ?
                """,
                Long.class,
                b.getId(),
                a.getId()
        );

        assertEquals(
                "/api/dependencies/" + id,

                result.getResponse().getHeader("Location")
        );

        call(
                operator,
                HttpMethod.GET,
                "/api/dependencies/" + id,
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.dependencyType").value("ON_SUCCESS"));

        assertEquals(1, auditCount(id));

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM audit_logs

                        WHERE resource_type = 'DEPENDENCY'

                          AND resource_id = ?

                          AND actor_user_id = ?

                          AND action = 'DEPENDENCY_CREATED'

                          AND previous_state IS NULL

                          AND new_state->>'version' = '0'

                          AND outcome = 'SUCCESS'
                        """,
                        Long.class,
                        Long.toString(id),
                        operator.getId()
                )
        );
    }

    @Test
    void shouldUpdateAndRecordBeforeAfterAudit()
            throws Exception {

        long id = create(operator, b, a);

        call(
                operator,
                HttpMethod.PUT,
                "/api/dependencies/" + id,
                updateBody(0, "ON_COMPLETION", false)
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.version").value(1))
                .andExpect(jsonPath("$.enabled").value(false))
                .andExpect(jsonPath("$.dependencyType").value("ON_COMPLETION"));

        assertEquals(2, auditCount(id));

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM audit_logs

                        WHERE resource_type = 'DEPENDENCY'

                          AND resource_id = ?

                          AND action = 'DEPENDENCY_UPDATED'

                          AND previous_state->>'enabled' = 'true'

                          AND new_state->>'enabled' = 'false'

                          AND previous_state->>'version' = '0'

                          AND new_state->>'version' = '1'
                        """,
                        Long.class,
                        Long.toString(id)
                )
        );
    }

    @Test
    void shouldAvoidAuditAndVersionChangeForNoOpUpdate()
            throws Exception {

        long id = create(operator, b, a);

        call(
                operator,
                HttpMethod.PUT,
                "/api/dependencies/" + id,
                updateBody(0, "ON_SUCCESS", true)
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.version").value(0));

        assertEquals(1, auditCount(id));
    }

    @Test
    void shouldReturnConflictForStaleVersion()
            throws Exception {

        long id = create(operator, b, a);

        call(
                operator,
                HttpMethod.PUT,
                "/api/dependencies/" + id,
                updateBody(0, "ON_COMPLETION", false)
        ).andExpect(status().isOk());

        call(
                operator,
                HttpMethod.PUT,
                "/api/dependencies/" + id,
                updateBody(0, "ON_SUCCESS", true)
        )
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code")
                        .value("DEPENDENCY_VERSION_CONFLICT"));

        assertEquals(2, auditCount(id));
    }

    @Test
    void shouldReturnConflictForDuplicateRelationship()
            throws Exception {

        long id = create(operator, b, a);

        call(
                operator,
                HttpMethod.POST,
                "/api/dependencies",
                createBody(b, a)
        )
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code")
                        .value("DEPENDENCY_ALREADY_EXISTS"));

        assertEquals(1, auditCount(id));
    }

    @Test
    void shouldRejectCycleAndInvalidPayload()
            throws Exception {

        create(operator, b, a);

        call(
                operator,
                HttpMethod.POST,
                "/api/dependencies",
                createBody(a, b)
        ).andExpect(status().isBadRequest());

        call(
                operator,
                HttpMethod.POST,
                "/api/dependencies",
                createBody(a, a)
        ).andExpect(status().isBadRequest());

        call(
                operator,
                HttpMethod.POST,
                "/api/dependencies",
                "{}"
        ).andExpect(status().isBadRequest());
    }

    @Test
    void shouldRequireAuthenticationAndWritePermission()
            throws Exception {

        call(
                null,
                HttpMethod.POST,
                "/api/dependencies",
                createBody(b, a)
        ).andExpect(status().isUnauthorized());

        call(
                viewer,
                HttpMethod.POST,
                "/api/dependencies",
                createBody(b, a)
        ).andExpect(status().isForbidden());

        long id = create(operator, b, a);

        call(
                viewer,
                HttpMethod.PUT,
                "/api/dependencies/" + id,
                updateBody(0, "ON_COMPLETION", false)
        ).andExpect(status().isForbidden());
    }

    @Test
    void shouldProtectBothDependencyEndpoints()
            throws Exception {

        Job foreign = job(otherOperator);

        call(
                operator,
                HttpMethod.POST,
                "/api/dependencies",
                createBody(b, foreign)
        ).andExpect(status().isForbidden());

        long id = create(
                administrator,
                b,
                foreign
        );

        call(
                operator,
                HttpMethod.GET,
                "/api/dependencies/" + id,
                null
        ).andExpect(status().isForbidden());

        call(
                administrator,
                HttpMethod.GET,
                "/api/dependencies/" + id,
                null
        ).andExpect(status().isOk());

        call(
                operator,
                HttpMethod.GET,
                "/api/jobs/" + b.getId() + "/dependencies",
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items").isEmpty());

        call(
                otherOperator,
                HttpMethod.GET,
                "/api/jobs/" + b.getId() + "/dependencies",
                null
        ).andExpect(status().isForbidden());
    }

    @Test
    void shouldListDependenciesUsingStableCursor()
            throws Exception {

        long first = create(operator, c, a);

        long second = create(operator, c, b);

        String path =
                "/api/jobs/" + c.getId() + "/dependencies";

        call(
                operator,
                HttpMethod.GET,
                path + "?limit=1",
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].id").value(first))
                .andExpect(jsonPath("$.nextCursor").value(first));

        call(
                operator,
                HttpMethod.GET,
                path + "?limit=1&afterId=" + first,
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].id").value(second))
                .andExpect(jsonPath("$.nextCursor").doesNotExist());

        call(
                operator,
                HttpMethod.GET,
                path + "?limit=101",
                null
        ).andExpect(status().isBadRequest());

        call(
                operator,
                HttpMethod.GET,
                path + "?afterId=-1",
                null
        ).andExpect(status().isBadRequest());
    }

    @Test
    void shouldAllowViewerToReadOwnedDependencies()
            throws Exception {

        Job first = job(viewer);

        Job second = job(viewer);

        long id = create(
                administrator,
                second,
                first
        );

        call(
                viewer,
                HttpMethod.GET,
                "/api/dependencies/" + id,
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(id));

        call(
                viewer,
                HttpMethod.GET,
                "/api/jobs/" + second.getId() + "/dependencies",
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].id").value(id));
    }
}
