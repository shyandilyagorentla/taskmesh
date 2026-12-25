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
class WorkflowApiIntegrationTest {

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

    @Autowired
    private WorkflowRepository workflows;

    private MockMvc mvc;

    private AppUser operator;

    private AppUser otherOperator;

    private AppUser administrator;

    private AppUser viewer;

    private Job a;

    private Job b;

    private Job c;

    private Job d;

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

        d = job(operator);
    }

    private AppUser user(UserRole role) {

        AppUser user = new AppUser();

        user.setEmail(
                "phase13-workflow-api-"
                        + UUID.randomUUID()
                        + "@taskmesh.test"
        );

        user.setFullName("Workflow API Test");

        user.setPasswordHash(
                "test-only-password-hash"
        );

        user.setRole(role);

        user.setEnabled(true);

        return users.saveAndFlush(user);
    }

    private Job job(AppUser owner) {

        Job job = new Job();

        job.setCreatedBy(owner.getId());

        job.setName(
                "phase13-workflow-api-"
                        + UUID.randomUUID()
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

    private static String body(
            Job target,
            UUID requestId
    ) {

        return """
                {
                    "targetJobId": %d,
                    "requestId": "%s"
                }
                """.formatted(
                target.getId(),
                requestId
        );
    }

    private WorkflowModels.Run create(
            AppUser actor,
            Job target
    ) throws Exception {

        UUID requestId = UUID.randomUUID();

        call(
                actor,
                HttpMethod.POST,
                "/api/workflows",
                body(target, requestId)
        ).andExpect(status().isCreated());

        return workflows.findByRequest(
                actor.getId(),
                requestId
        ).orElseThrow();
    }

    private String path(WorkflowModels.Run run) {

        return "/api/workflows/"
                + run.workflowId();
    }

    private void dependency(
            Job dependent,
            Job prerequisite,
            String type
    ) {

        jdbc.update(
                """
                INSERT INTO job_dependencies (
                    job_id,
                    depends_on_job_id,
                    dependency_type,
                    enabled,
                    created_by
                )
                VALUES (?, ?, ?, true, ?)
                """,

                dependent.getId(),

                prerequisite.getId(),

                type,

                operator.getId()
        );
    }

    private void diamond() {

        dependency(b, a, "ON_SUCCESS");

        dependency(c, a, "ON_SUCCESS");

        dependency(d, b, "ON_SUCCESS");

        dependency(d, c, "ON_COMPLETION");
    }

    private long count(
            String sql,
            Object... arguments
    ) {

        return jdbc.queryForObject(
                sql,
                Long.class,
                arguments
        );
    }

    @Test
    void shouldCreateWorkflowWithPublicIdentity()
            throws Exception {

        UUID requestId = UUID.randomUUID();

        var response = call(
                operator,
                HttpMethod.POST,
                "/api/workflows",
                body(d, requestId)
        )
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.workflowId").isNotEmpty())
                .andExpect(jsonPath("$.requestId").value(requestId.toString()))
                .andExpect(jsonPath("$.targetJobId").value(d.getId()))
                .andExpect(jsonPath("$.status").value("RUNNING"))
                .andExpect(jsonPath("$.version").value(0))
                .andExpect(jsonPath("$.id").doesNotExist())
                .andReturn();

        var run = workflows.findByRequest(
                operator.getId(),
                requestId
        ).orElseThrow();

        assertEquals(
                path(run),

                response.getResponse()
                        .getHeader("Location")
        );

        call(
                operator,
                HttpMethod.GET,
                path(run),
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.workflowId")
                        .value(run.workflowId().toString()))
                .andExpect(jsonPath("$.requestedBy")
                        .value(operator.getId()));

        assertEquals(
                0,
                count("SELECT COUNT(*) FROM job_executions")
        );
    }

    @Test
    void shouldReplayIdenticalRequestWithoutDuplicateWorkflow()
            throws Exception {

        UUID requestId = UUID.randomUUID();

        String payload = body(d, requestId);

        call(
                operator,
                HttpMethod.POST,
                "/api/workflows",
                payload
        ).andExpect(status().isCreated());

        var run = workflows.findByRequest(
                operator.getId(),
                requestId
        ).orElseThrow();

        for (int attempt = 0; attempt < 5; attempt++) {

            call(
                    operator,
                    HttpMethod.POST,
                    "/api/workflows",
                    payload
            )
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.workflowId")
                            .value(run.workflowId().toString()));
        }

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM workflow_runs
                        WHERE requested_by = ?
                          AND request_id = ?
                        """,

                        operator.getId(),

                        requestId
                )
        );

        assertEquals(
                1,
                count(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE resource_type = 'WORKFLOW'
                          AND resource_id = ?
                          AND action = 'WORKFLOW_CREATED'
                        """,

                        run.workflowId().toString()
                )
        );
    }

    @Test
    void shouldRejectRequestReuseForDifferentTarget()
            throws Exception {

        UUID requestId = UUID.randomUUID();

        call(
                operator,
                HttpMethod.POST,
                "/api/workflows",
                body(d, requestId)
        ).andExpect(status().isCreated());

        call(
                operator,
                HttpMethod.POST,
                "/api/workflows",
                body(a, requestId)
        )
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code")
                        .value("WORKFLOW_REQUEST_CONFLICT"));

        assertEquals(
                1,

                count(
                        """
                        SELECT COUNT(*)
                        FROM workflow_runs
                        WHERE requested_by = ?
                        """,

                        operator.getId()
                )
        );
    }

    @Test
    void shouldValidateWorkflowCreationPayload()
            throws Exception {

        call(
                operator,
                HttpMethod.POST,
                "/api/workflows",
                "{}"
        ).andExpect(status().isBadRequest());

        call(
                operator,
                HttpMethod.POST,
                "/api/workflows",
                """
                {
                    "targetJobId": 0,
                    "requestId": "%s"
                }
                """.formatted(UUID.randomUUID())
        ).andExpect(status().isBadRequest());

        call(
                operator,
                HttpMethod.POST,
                "/api/workflows",
                """
                {
                    "targetJobId": 1,
                    "requestId": "invalid-uuid"
                }
                """
        ).andExpect(status().isBadRequest());
    }

    @Test
    void shouldRequireAuthenticationAndCreationRole()
            throws Exception {

        call(
                null,
                HttpMethod.POST,
                "/api/workflows",
                body(d, UUID.randomUUID())
        ).andExpect(status().isUnauthorized());

        call(
                null,
                HttpMethod.GET,
                "/api/workflows",
                null
        ).andExpect(status().isUnauthorized());

        call(
                viewer,
                HttpMethod.POST,
                "/api/workflows",
                body(d, UUID.randomUUID())
        ).andExpect(status().isForbidden());

        call(
                viewer,
                HttpMethod.GET,
                "/api/workflows",
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items").isEmpty());
    }

    @Test
    void shouldRetrieveCompleteOrderedWorkflowGraph()
            throws Exception {

        diamond();

        var run = create(operator, d);

        call(
                operator,
                HttpMethod.GET,
                path(run) + "/graph",
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.workflow.workflowId")
                        .value(run.workflowId().toString()))
                .andExpect(jsonPath("$.nodes.length()").value(4))
                .andExpect(jsonPath("$.edges.length()").value(4))
                .andExpect(jsonPath("$.nodes[0].jobId").value(a.getId()))
                .andExpect(jsonPath("$.nodes[1].jobId").value(b.getId()))
                .andExpect(jsonPath("$.nodes[2].jobId").value(c.getId()))
                .andExpect(jsonPath("$.nodes[3].jobId").value(d.getId()))
                .andExpect(jsonPath("$.nodes[0].status").value("WAITING"))
                .andExpect(jsonPath("$.nodes[0].executionId").doesNotExist())
                .andExpect(jsonPath("$.nodes[0].executionRowId").doesNotExist())
                .andExpect(jsonPath("$.nodes[0].snapshot.jobType")
                        .value("SIMULATION"))
                .andExpect(jsonPath("$.edges[3].dependencyType")
                        .value("ON_COMPLETION"));
    }

    @Test
    void shouldFilterHistoryBeforeApplyingPagination()
            throws Exception {

        var first = create(operator, a);

        Job foreignJob = job(otherOperator);

        create(otherOperator, foreignJob);

        var second = create(operator, b);

        call(
                operator,
                HttpMethod.GET,
                "/api/workflows?limit=1",
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].workflowId")
                        .value(first.workflowId().toString()))
                .andExpect(jsonPath("$.nextCursor").value(first.id()));

        call(
                operator,
                HttpMethod.GET,

                "/api/workflows?limit=1&afterId="
                        + first.id(),

                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(1))
                .andExpect(jsonPath("$.items[0].workflowId")
                        .value(second.workflowId().toString()))
                .andExpect(jsonPath("$.nextCursor").doesNotExist());
    }

    @Test
    void shouldRejectInvalidHistoryPagination()
            throws Exception {

        for (String query : new String[] {
                "?limit=0",
                "?limit=101",
                "?afterId=-1"
        }) {

            call(
                    operator,
                    HttpMethod.GET,
                    "/api/workflows" + query,
                    null
            ).andExpect(status().isBadRequest());
        }
    }

    @Test
    void shouldProtectWorkflowOwnershipAndUnknownIdentity()
            throws Exception {

        var run = create(operator, d);

        call(
                otherOperator,
                HttpMethod.GET,
                path(run),
                null
        ).andExpect(status().isForbidden());

        call(
                otherOperator,
                HttpMethod.GET,
                path(run) + "/graph",
                null
        ).andExpect(status().isForbidden());

        call(
                otherOperator,
                HttpMethod.GET,
                "/api/workflows",
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items").isEmpty());

        call(
                operator,
                HttpMethod.GET,
                "/api/workflows/" + UUID.randomUUID(),
                null
        )
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.code")
                        .value("WORKFLOW_ACCESS_DENIED"));
    }

    @Test
    void shouldAllowAdministratorToReadCrossOwnerWorkflows()
            throws Exception {

        var first = create(operator, d);

        Job foreign = job(otherOperator);

        var second = create(otherOperator, foreign);

        call(
                administrator,
                HttpMethod.GET,
                path(first) + "/graph",
                null
        ).andExpect(status().isOk());

        call(
                administrator,
                HttpMethod.GET,
                path(second),
                null
        ).andExpect(status().isOk());

        call(
                administrator,
                HttpMethod.GET,
                "/api/workflows",
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(2));
    }

    @Test
    void shouldAllowReadOnlyAccessAfterRoleChangesToViewer()
            throws Exception {

        var run = create(operator, d);

        operator.setRole(UserRole.VIEWER);

        users.saveAndFlush(operator);

        call(
                operator,
                HttpMethod.GET,
                path(run),
                null
        ).andExpect(status().isOk());

        call(
                operator,
                HttpMethod.GET,
                path(run) + "/graph",
                null
        ).andExpect(status().isOk());

        call(
                operator,
                HttpMethod.GET,
                "/api/workflows",
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items.length()").value(1));

        call(
                operator,
                HttpMethod.POST,
                "/api/workflows",
                body(d, UUID.randomUUID())
        ).andExpect(status().isForbidden());
    }

    @Test
    void shouldRecheckAccessToEverySnapshottedJob()
            throws Exception {

        diamond();

        var run = create(operator, d);

        jdbc.update(
                """
                UPDATE jobs
                SET created_by = ?
                WHERE id = ?
                """,

                otherOperator.getId(),

                a.getId()
        );

        call(
                operator,
                HttpMethod.GET,
                path(run),
                null
        ).andExpect(status().isForbidden());

        call(
                operator,
                HttpMethod.GET,
                path(run) + "/graph",
                null
        ).andExpect(status().isForbidden());

        call(
                operator,
                HttpMethod.GET,
                "/api/workflows",
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items").isEmpty());

        call(
                administrator,
                HttpMethod.GET,
                path(run) + "/graph",
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.nodes.length()").value(4));
    }

    @Test
    void shouldScopeRequestIdentityToRequester()
            throws Exception {

        UUID requestId = UUID.randomUUID();

        Job foreign = job(otherOperator);

        call(
                operator,
                HttpMethod.POST,
                "/api/workflows",
                body(d, requestId)
        ).andExpect(status().isCreated());

        call(
                otherOperator,
                HttpMethod.POST,
                "/api/workflows",
                body(foreign, requestId)
        ).andExpect(status().isCreated());

        var first = workflows.findByRequest(
                operator.getId(),
                requestId
        ).orElseThrow();

        var second = workflows.findByRequest(
                otherOperator.getId(),
                requestId
        ).orElseThrow();

        assertNotEquals(
                first.workflowId(),
                second.workflowId()
        );

        assertEquals(
                2,
                count(
                        """
                        SELECT COUNT(*)
                        FROM workflow_runs
                        WHERE request_id = ?
                        """,

                        requestId
                )
        );
    }

    @Test
    void shouldReturnOriginalConfigurationAfterJobEdits()
            throws Exception {

        var original = create(operator, d);

        jdbc.update(
                """
                UPDATE jobs

                SET priority = 'CRITICAL',

                    payload = '{"durationMs":900}'::jsonb,

                    version = version + 1

                WHERE id = ?
                """,

                d.getId()
        );

        var next = create(operator, d);

        call(
                operator,
                HttpMethod.GET,
                path(original) + "/graph",
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.nodes[0].snapshot.priority")
                        .value("NORMAL"))
                .andExpect(jsonPath("$.nodes[0].snapshot.jobVersion")
                        .value(0));

        call(
                operator,
                HttpMethod.GET,
                path(next) + "/graph",
                null
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.nodes[0].snapshot.priority")
                        .value("CRITICAL"))
                .andExpect(jsonPath("$.nodes[0].snapshot.jobVersion")
                        .value(1));
    }

    @Test
    void shouldExposePublicExecutionIdentityForReleasedNode()
            throws Exception {

        dependency(d, a, "ON_SUCCESS");

        var run = create(operator, d);

        UUID executionId = jdbc.queryForObject(
                """
                INSERT INTO job_executions (

                    job_id,

                    trigger_type,

                    job_type,

                    priority,

                    payload,

                    timeout_seconds,

                    max_retries,

                    retry_delay_seconds,

                    retry_strategy,

                    retry_max_delay_seconds,

                    retry_jitter_percent,

                    scheduled_at,

                    available_at
                )

                SELECT

                    id,

                    'DEPENDENCY',

                    job_type,

                    priority,

                    payload,

                    timeout_seconds,

                    max_retries,

                    retry_delay_seconds,

                    retry_strategy,

                    retry_max_delay_seconds,

                    retry_jitter_percent,

                    CURRENT_TIMESTAMP,

                    CURRENT_TIMESTAMP

                FROM jobs

                WHERE id = ?

                RETURNING execution_id
                """,

                UUID.class,

                a.getId()
        );

        assertNotNull(executionId);

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE workflow_run_nodes n

                        SET status = 'RELEASED',

                            execution_row_id = e.id,

                            released_at = clock_timestamp(),

                            updated_at = clock_timestamp(),

                            version = n.version + 1

                        FROM job_executions e

                        WHERE n.run_id = ?

                          AND n.job_id = ?

                          AND e.execution_id = ?

                          AND e.job_id = n.job_id
                        """,

                        run.id(),

                        a.getId(),

                        executionId
                )
        );

        call(

                operator,

                HttpMethod.GET,

                path(run) + "/graph",

                null

        )

                .andExpect(status().isOk())

                .andExpect(jsonPath("$.nodes.length()")
                        .value(2))

                .andExpect(jsonPath("$.nodes[0].jobId")
                        .value(a.getId()))

                .andExpect(jsonPath("$.nodes[0].status")
                        .value("RELEASED"))

                .andExpect(jsonPath("$.nodes[0].executionId")
                        .value(executionId.toString()))

                .andExpect(jsonPath("$.nodes[0].executionRowId")
                        .doesNotExist())

                .andExpect(jsonPath("$.nodes[0].version")
                        .value(1))

                .andExpect(jsonPath("$.nodes[1].jobId")
                        .value(d.getId()))

                .andExpect(jsonPath("$.nodes[1].status")
                        .value("WAITING"))

                .andExpect(jsonPath("$.nodes[1].executionId")
                        .doesNotExist());
    }

}
