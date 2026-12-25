package com.taskmesh.backend.workflow;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;

import com.taskmesh.backend.security.JwtService;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobStatus;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.UserRole;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.context.WebApplicationContext;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import static org.springframework.security.test.web.servlet.setup
        .SecurityMockMvcConfigurers.springSecurity;

import static org.springframework.test.web.servlet.request
        .MockMvcRequestBuilders.*;

import static org.springframework.test.web.servlet.result
        .MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class WorkflowCancellationApiIntegrationTest {

    @Autowired
    private WebApplicationContext context;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JobRepository jobs;

    @Autowired
    private JwtService jwtService;

    @Autowired
    private WorkflowCreationService creation;

    @Autowired
    private WorkflowRepository workflows;

    @Autowired
    private WorkflowOrchestrationProcessor orchestration;

    private MockMvc mvc;

    private AppUser operator;

    private AppUser otherOperator;

    private AppUser administrator;

    private AppUser viewer;

    private Job a;

    private Job b;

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
                .webAppContextSetup(context)
                .apply(springSecurity())
                .build();

        operator = user(UserRole.OPERATOR);

        otherOperator = user(UserRole.OPERATOR);

        administrator = user(UserRole.ADMIN);

        viewer = user(UserRole.VIEWER);

        a = job(operator);

        b = job(operator);
    }

    private AppUser user(UserRole role) {

        AppUser user = new AppUser();

        user.setEmail(
                "phase13-cancel-api-"
                        + UUID.randomUUID()
                        + "@taskmesh.test"
        );

        user.setFullName(
                "Workflow Cancellation API Test"
        );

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
                "phase13-cancel-api-" + UUID.randomUUID()
        );

        job.setJobType(JobType.SIMULATION);

        job.setPriority(JobPriority.NORMAL);

        job.setStatus(JobStatus.ACTIVE);

        job.setPayload(
                Map.of("durationMs", 100)
        );

        job.setTimeoutSeconds(120);

        job.setMaxRetries(2);

        job.setRetryDelaySeconds(5);

        return jobs.saveAndFlush(job);
    }

    private void dependency(
            Job dependent,
            Job prerequisite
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

                VALUES (?, ?, 'ON_SUCCESS', true, ?)
                """,

                dependent.getId(),

                prerequisite.getId(),

                operator.getId()
        );
    }

    private WorkflowModels.Run create(
            AppUser actor,
            Job target
    ) {

        var jwt = Jwt.withTokenValue("workflow-test-fixture")

                .header("alg", "none")

                .subject(actor.getId().toString())

                .build();

        var authentication =
                new JwtAuthenticationToken(

                        jwt,

                        List.of(
                                new SimpleGrantedAuthority(
                                        "ROLE_" + actor.getRole().name()
                                )
                        )
                );

        var securityContext =
                SecurityContextHolder.createEmptyContext();

        securityContext.setAuthentication(authentication);

        SecurityContextHolder.setContext(securityContext);

        try {

            return creation.create(
                    target.getId(),
                    UUID.randomUUID()
            ).run();

        } finally {

            SecurityContextHolder.clearContext();
        }
    }

    private String token(AppUser actor) {

        return jwtService.issueAccessToken(actor)
                .getTokenValue();
    }

    private ResultActions cancelWithToken(
            String accessToken,
            UUID workflowId,
            String body
    ) throws Exception {

        var request = post(
                "/api/workflows/"
                        + workflowId
                        + "/cancel"
        );

        if (accessToken != null) {

            request.header(
                    "Authorization",
                    "Bearer " + accessToken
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

    private ResultActions cancel(
            AppUser actor,
            UUID workflowId,
            long version
    ) throws Exception {

        return cancelWithToken(

                actor == null ? null : token(actor),

                workflowId,

                """
                {"expectedVersion": %d}
                """.formatted(version)
        );
    }

    private WorkflowModels.Run persisted(long id) {

        return workflows.findById(id).orElseThrow();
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

    private long requestAuditCount(UUID workflowId) {

        return count(
                """
                SELECT COUNT(*)

                FROM audit_logs

                WHERE resource_type = 'WORKFLOW'

                  AND resource_id = ?

                  AND action =
                      'WORKFLOW_CANCEL_REQUESTED'
                """,

                workflowId.toString()
        );
    }

    @Test
    void shouldAcceptCancellationAndAttributeAuditToUser()
            throws Exception {

        var run = create(operator, a);

        cancel(
                operator,
                run.workflowId(),
                0
        )
                .andExpect(status().isAccepted())

                .andExpect(
                        jsonPath("$.workflowId")
                                .value(run.workflowId().toString())
                )

                .andExpect(
                        jsonPath("$.status")
                                .value("CANCEL_REQUESTED")
                )

                .andExpect(
                        jsonPath("$.version").value(1)
                )

                .andExpect(
                        jsonPath("$.cancellationRequestedAt")
                                .isNotEmpty()
                )

                .andExpect(
                        jsonPath("$.id").doesNotExist()
                );

        var requested = persisted(run.id());

        assertEquals(
                WorkflowRunStatus.CANCEL_REQUESTED,
                requested.status()
        );

        assertNotNull(
                requested.cancellationRequestedAt()
        );

        assertEquals(
                1,
                requestAuditCount(run.workflowId())
        );

        assertEquals(
                1,

                count(
                        """
                        SELECT COUNT(*)

                        FROM audit_logs

                        WHERE resource_type = 'WORKFLOW'

                          AND resource_id = ?

                          AND action =
                              'WORKFLOW_CANCEL_REQUESTED'

                          AND actor_type = 'USER'

                          AND actor_user_id = ?

                          AND actor_identifier = ?

                          AND previous_state->>'status'
                              = 'RUNNING'

                          AND new_state->>'status'
                              = 'CANCEL_REQUESTED'
                        """,

                        run.workflowId().toString(),

                        operator.getId(),

                        "user:" + operator.getId()
                )
        );
    }

    @Test
    void shouldReplayCancellationWithoutDuplicateMutation()
            throws Exception {

        var run = create(operator, a);

        cancel(operator, run.workflowId(), 0)

                .andExpect(status().isAccepted());

        var original = persisted(run.id());

        for (int attempt = 0; attempt < 5; attempt++) {

            cancel(operator, run.workflowId(), 0)

                    .andExpect(status().isAccepted())

                    .andExpect(
                            jsonPath("$.version").value(1)
                    );
        }

        assertEquals(
                original,
                persisted(run.id())
        );

        assertEquals(
                1,
                requestAuditCount(run.workflowId())
        );
    }

    @Test
    void shouldRejectStaleCancellationVersion()
            throws Exception {

        var run = create(operator, a);

        cancel(operator, run.workflowId(), 99)

                .andExpect(status().isConflict())

                .andExpect(
                        jsonPath("$.code")
                                .value("WORKFLOW_VERSION_CONFLICT")
                );

        assertEquals(
                run,
                persisted(run.id())
        );

        assertEquals(
                0,
                requestAuditCount(run.workflowId())
        );
    }

    @Test
    void shouldRequireAuthenticationAndCancellationRole()
            throws Exception {

        var run = create(operator, a);

        cancel(null, run.workflowId(), 0)

                .andExpect(status().isUnauthorized());

        cancel(viewer, run.workflowId(), 0)

                .andExpect(status().isForbidden());

        assertEquals(
                run,
                persisted(run.id())
        );

        assertEquals(
                0,
                requestAuditCount(run.workflowId())
        );
    }

    @Test
    void shouldProtectWorkflowOwnershipAndUnknownIdentity()
            throws Exception {

        var run = create(operator, a);

        cancel(otherOperator, run.workflowId(), 0)

                .andExpect(status().isForbidden())

                .andExpect(
                        jsonPath("$.code")
                                .value("WORKFLOW_ACCESS_DENIED")
                );

        cancel(operator, UUID.randomUUID(), 0)

                .andExpect(status().isForbidden())

                .andExpect(
                        jsonPath("$.code")
                                .value("WORKFLOW_ACCESS_DENIED")
                );

        assertEquals(
                run,
                persisted(run.id())
        );

        assertEquals(
                0,
                requestAuditCount(run.workflowId())
        );
    }

    @Test
    void shouldAllowAdministratorToCancelAnotherUsersWorkflow()
            throws Exception {

        var run = create(operator, a);

        cancel(administrator, run.workflowId(), 0)

                .andExpect(status().isAccepted())

                .andExpect(
                        jsonPath("$.status")
                                .value("CANCEL_REQUESTED")
                );

        assertEquals(
                1,

                count(
                        """
                        SELECT COUNT(*)

                        FROM audit_logs

                        WHERE resource_type = 'WORKFLOW'

                          AND resource_id = ?

                          AND action =
                              'WORKFLOW_CANCEL_REQUESTED'

                          AND actor_type = 'USER'

                          AND actor_user_id = ?
                        """,

                        run.workflowId().toString(),

                        administrator.getId()
                )
        );
    }

    @Test
    void shouldRecheckCurrentDatabaseRoleDespiteExistingToken()
            throws Exception {

        var run = create(operator, a);

        String previousToken = token(operator);

        jdbc.update(
                """
                UPDATE app_users

                SET role = 'VIEWER',

                    version = version + 1

                WHERE id = ?
                """,

                operator.getId()
        );

        cancelWithToken(
                previousToken,
                run.workflowId(),
                "{\"expectedVersion\":0}"
        )
                .andExpect(status().isForbidden());

        assertEquals(
                run,
                persisted(run.id())
        );

        assertEquals(
                0,
                requestAuditCount(run.workflowId())
        );
    }

    @Test
    void shouldRejectCancellationAfterPrerequisiteOwnershipChanges()
            throws Exception {

        dependency(b, a);

        var run = create(operator, b);

        jdbc.update(
                """
                UPDATE jobs

                SET created_by = ?,

                    version = version + 1

                WHERE id = ?
                """,

                otherOperator.getId(),

                a.getId()
        );

        cancel(operator, run.workflowId(), 0)

                .andExpect(status().isForbidden());

        assertEquals(
                run,
                persisted(run.id())
        );

        assertEquals(
                0,
                requestAuditCount(run.workflowId())
        );

        cancel(administrator, run.workflowId(), 0)

                .andExpect(status().isAccepted());
    }

    @Test
    void shouldValidateCancellationRequestPayload()
            throws Exception {

        var run = create(operator, a);

        for (String body : new String[]{

                "{}",

                "{\"expectedVersion\":null}",

                "{\"expectedVersion\":-1}",

                "{\"expectedVersion\":\"invalid\"}",

                "{malformed"
        }) {

            cancelWithToken(
                    token(operator),
                    run.workflowId(),
                    body
            )
                    .andExpect(status().isBadRequest());
        }

        cancelWithToken(
                token(operator),
                run.workflowId(),
                null
        )
                .andExpect(status().isBadRequest());

        assertEquals(
                run,
                persisted(run.id())
        );

        assertEquals(
                0,
                requestAuditCount(run.workflowId())
        );
    }

    @Test
    void shouldProcessAcceptedCancellationAndReturnTerminalState()
            throws Exception {

        dependency(b, a);

        var run = create(operator, b);

        cancel(operator, run.workflowId(), 0)

                .andExpect(status().isAccepted());

        assertEquals(
                WorkflowRunStatus.CANCEL_REQUESTED,
                persisted(run.id()).status()
        );

        var processed = orchestration.process(
                run.id(),
                10
        );

        assertEquals(
                0,
                processed.releasedNodes()
        );

        var completed = persisted(run.id());

        assertEquals(
                WorkflowRunStatus.CANCELLED,
                completed.status()
        );

        assertEquals(2, completed.version());

        assertNotNull(completed.completedAt());

        for (var node : workflows.findNodes(run.id())) {

            assertEquals(
                    WorkflowNodeStatus.CANCELLED,
                    node.status()
            );

            assertNull(node.executionRowId());
        }

        cancel(operator, run.workflowId(), 0)

                .andExpect(status().isOk())

                .andExpect(
                        jsonPath("$.status").value("CANCELLED")
                )

                .andExpect(
                        jsonPath("$.version").value(2)
                )

                .andExpect(
                        jsonPath("$.completedAt").isNotEmpty()
                );

        assertEquals(
                completed,
                persisted(run.id())
        );

        assertEquals(
                1,
                requestAuditCount(run.workflowId())
        );

        assertEquals(
                0,

                count(
                        """
                        SELECT COUNT(*)

                        FROM workflow_run_nodes

                        WHERE run_id = ?

                          AND execution_row_id IS NOT NULL
                        """,

                        run.id()
                )
        );

        cancel(otherOperator, run.workflowId(), 2)

                .andExpect(status().isForbidden());
    }

    @Test
    void shouldRejectDisabledActorWithPreviouslyIssuedToken()
            throws Exception {

        var run = create(operator, a);

        String previousToken = token(operator);

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE app_users
                        SET enabled = false,
                            version = version + 1
                        WHERE id = ?
                        """,
                        operator.getId()
                )
        );

        cancelWithToken(
                previousToken,
                run.workflowId(),
                "{\"expectedVersion\":0}"
        )
                .andExpect(status().isForbidden());

        assertEquals(
                run,
                persisted(run.id())
        );

        assertEquals(
                0,
                requestAuditCount(
                        run.workflowId()
                )
        );
    }

    @Test
    void shouldRecheckOwnershipBeforeReplayingAcceptedCancellation()
            throws Exception {

        dependency(b, a);

        var run = create(operator, b);

        cancel(
                operator,
                run.workflowId(),
                0
        )
                .andExpect(status().isAccepted());

        var accepted = persisted(run.id());

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE jobs
                        SET created_by = ?,
                            version = version + 1
                        WHERE id = ?
                        """,
                        otherOperator.getId(),
                        a.getId()
                )
        );

        cancel(
                operator,
                run.workflowId(),
                0
        )
                .andExpect(status().isForbidden());

        assertEquals(
                accepted,
                persisted(run.id())
        );

        assertEquals(
                1,
                requestAuditCount(
                        run.workflowId()
                )
        );

        cancel(
                administrator,
                run.workflowId(),
                0
        )
                .andExpect(status().isAccepted());

        assertEquals(
                1,
                requestAuditCount(
                        run.workflowId()
                )
        );

        orchestration.process(run.id(), 10);

        assertEquals(
                WorkflowRunStatus.CANCELLED,
                persisted(run.id()).status()
        );
    }

}
