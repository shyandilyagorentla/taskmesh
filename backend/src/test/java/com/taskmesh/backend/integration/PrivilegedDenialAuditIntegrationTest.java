package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.security.JwtService;
import com.taskmesh.common.domain.UserRole;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.core.authority.SimpleGrantedAuthority;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.context.WebApplicationContext;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import static org.springframework.security.test.web.servlet.setup
        .SecurityMockMvcConfigurers.springSecurity;

import static org.springframework.security.test.web.servlet.request
        .SecurityMockMvcRequestPostProcessors.jwt;

import static org.springframework.test.web.servlet.request
        .MockMvcRequestBuilders.*;

import static org.springframework.test.web.servlet.result
        .MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
class PrivilegedDenialAuditIntegrationTest {

    @Autowired
    private WebApplicationContext context;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JwtService tokens;

    @Autowired
    private JdbcTemplate jdbc;

    private MockMvc mvc;

    private final List<Long> fixtureIds =
            new ArrayList<>();

    @BeforeEach
    void setup() {

        requireTestDatabase();

        assertFalse(
                TransactionSynchronizationManager
                        .isActualTransactionActive()
        );

        mvc = MockMvcBuilders
                .webAppContextSetup(context)
                .apply(springSecurity())
                .build();
    }

    private void requireTestDatabase() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );
    }

    @AfterEach
    void cleanup() {

        requireTestDatabase();

        for (Long id : fixtureIds) {

            jdbc.update(
                    """
                    DELETE FROM audit_logs
                    WHERE actor_user_id = ?
                    """,
                    id
            );

            jdbc.update(
                    """
                    DELETE FROM app_users
                    WHERE id = ?
                      AND full_name =
                          'Privileged Denial Audit Test'
                    """,
                    id
            );
        }
    }

    private AppUser user(UserRole role) {

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName(
                "Privileged Denial Audit Test"
        );

        user.setPasswordHash(
                "test-only-password-hash"
        );

        user.setRole(role);
        user.setEnabled(true);

        user = users.saveAndFlush(user);

        fixtureIds.add(user.getId());

        return user;
    }

    private String token(AppUser user) {

        return tokens.issueAccessToken(user)
                .getTokenValue();
    }

    private long deniedCount(AppUser actor) {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_user_id = ?
                  AND action =
                      'PRIVILEGED_ACCESS_DENIED'
                """,
                Long.class,
                actor.getId()
        );
    }

    private void assertDenial(
            AppUser actor,
            String operation
    ) {

        assertEquals(
                1L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE actor_user_id = ?
                          AND actor_type = 'USER'
                          AND actor_identifier = ?
                          AND action =
                              'PRIVILEGED_ACCESS_DENIED'
                          AND resource_type = 'PRIVILEGED_API'
                          AND resource_id IS NULL
                          AND outcome = 'DENIED'
                          AND previous_state IS NULL
                          AND new_state IS NULL
                          AND metadata =
                              jsonb_build_object(
                                  'operation', CAST(? AS text),
                                  'httpStatus', 403
                              )
                        """,
                        Long.class,
                        actor.getId(),
                        "user:" + actor.getId(),
                        operation
                )
        );
    }

    @Test
    void shouldAuditViewerExecutionControlDenialsExactlyOnce()
            throws Exception {

        AppUser viewer = user(UserRole.VIEWER);

        UUID executionId = UUID.randomUUID();

        for (String command : List.of("cancel", "retry")) {

            mvc.perform(
                    post("/api/executions/{id}/{command}",
                            executionId, command)
                            .header(
                                    "Authorization",
                                    "Bearer " + token(viewer)
                            )
                            .contentType(
                                    MediaType.APPLICATION_JSON
                            )
                            .content(
                                    """
                                    {"expectedVersion":0}
                                    """
                            )
            ).andExpect(status().isForbidden());
        }

        assertEquals(2L, deniedCount(viewer));

        assertDenial(viewer, "EXECUTION_CANCEL");
        assertDenial(viewer, "EXECUTION_RETRY");

        assertEquals(
                0L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE actor_user_id = ?
                          AND outcome = 'SUCCESS'
                        """,
                        Long.class,
                        viewer.getId()
                )
        );
    }

    @Test
    void shouldAuditOperatorAdministrativeDenials()
            throws Exception {

        AppUser operator = user(UserRole.OPERATOR);

        String bearer = token(operator);

        mvc.perform(
                get("/api/admin/users")
                        .header(
                                "Authorization",
                                "Bearer " + bearer
                        )
        ).andExpect(status().isForbidden());

        mvc.perform(
                post("/api/admin/workers/123/drain")
                        .header(
                                "Authorization",
                                "Bearer " + bearer
                        )
                        .contentType(
                                MediaType.APPLICATION_JSON
                        )
                        .content("{}")
        ).andExpect(status().isForbidden());

        assertEquals(2L, deniedCount(operator));

        assertDenial(operator, "ACCOUNT_LIST");
        assertDenial(operator, "WORKER_DRAIN");

        var rows = jdbc.queryForList(
                """
                SELECT to_jsonb(a)::text
                FROM audit_logs a
                WHERE actor_user_id = ?
                  AND action =
                      'PRIVILEGED_ACCESS_DENIED'
                """,
                String.class,
                operator.getId()
        );

        assertEquals(2, rows.size());

        for (String row : rows) {

            assertFalse(row.contains(bearer));

            assertFalse(
                    row.contains(operator.getEmail())
            );

            assertFalse(
                    row.contains(operator.getPasswordHash())
            );

            assertFalse(
                    row.contains("/api/admin")
            );
        }
    }

    @Test
    void shouldCommitDenialAfterCurrentAdministratorCheckRejectsRequest()
            throws Exception {

        AppUser viewer = user(UserRole.VIEWER);

        /*
         * Supply stale ADMIN authority deliberately.
         * The real account service must revalidate the
         * current database role and reject the operation.
         */
        mvc.perform(
                get("/api/admin/users")
                        .with(
                                jwt()
                                        .jwt(t -> t.subject(
                                                viewer.getId()
                                                        .toString()
                                        ))
                                        .authorities(
                                                new SimpleGrantedAuthority(
                                                        "ROLE_ADMIN"
                                                )
                                        )
                        )
        ).andExpect(status().isForbidden());

        assertFalse(
                TransactionSynchronizationManager
                        .isActualTransactionActive()
        );

        assertEquals(1L, deniedCount(viewer));

        assertDenial(viewer, "ACCOUNT_LIST");

        assertEquals(
                0L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE actor_user_id = ?
                          AND action = 'USER_LIST_ACCESSED'
                        """,
                        Long.class,
                        viewer.getId()
                )
        );
    }

    @Test
    void shouldCommitDenialAfterCurrentJobPermissionCheckRejectsRequest()
            throws Exception {

        AppUser viewer = user(UserRole.VIEWER);

        mvc.perform(
                post("/api/jobs/123/pause")
                        .with(
                                jwt()
                                        .jwt(t -> t.subject(
                                                viewer.getId()
                                                        .toString()
                                        ))
                                        .authorities(
                                                new SimpleGrantedAuthority(
                                                        "ROLE_OPERATOR"
                                                )
                                        )
                        )
                        .contentType(
                                MediaType.APPLICATION_JSON
                        )
                        .content(
                                """
                                {"expectedVersion":0}
                                """
                        )
        ).andExpect(status().isForbidden());

        assertFalse(
                TransactionSynchronizationManager
                        .isActualTransactionActive()
        );

        assertEquals(1L, deniedCount(viewer));

        assertDenial(viewer, "JOB_PAUSE");

        assertEquals(
                "VIEWER",
                jdbc.queryForObject(
                        """
                        SELECT role
                        FROM app_users
                        WHERE id = ?
                        """,
                        String.class,
                        viewer.getId()
                )
        );
    }

    @Test
    void shouldPreserveSuccessfulAdministrativeAuditAndMissingAccountSemantics()
            throws Exception {

        AppUser admin = user(UserRole.ADMIN);
        AppUser target = user(UserRole.OPERATOR);

        String bearer = token(admin);

        mvc.perform(
                get("/api/admin/users/{id}", target.getId())
                        .header(
                                "Authorization",
                                "Bearer " + bearer
                        )
        )
                .andExpect(status().isOk())
                .andExpect(
                        jsonPath("$.email")
                                .value(target.getEmail())
                );

        mvc.perform(
                get("/api/admin/users/{id}", Long.MAX_VALUE)
                        .header(
                                "Authorization",
                                "Bearer " + bearer
                        )
        ).andExpect(status().isNotFound());

        assertEquals(0L, deniedCount(admin));

        /*
         * This read occurs outside the service transaction:
         * the successful access audit must be committed.
         */
        assertEquals(
                1L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE actor_user_id = ?
                          AND action = 'USER_DETAILS_ACCESSED'
                          AND resource_id = ?
                          AND outcome = 'SUCCESS'
                        """,
                        Long.class,
                        admin.getId(),
                        target.getId().toString()
                )
        );
    }

    @Test
    void shouldExcludeUnknownRoutesAndUnauthenticatedRequests()
            throws Exception {

        AppUser viewer = user(UserRole.VIEWER);

        long before = jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE action = 'PRIVILEGED_ACCESS_DENIED'
                """,
                Long.class
        );

        mvc.perform(
                get("/api/unknown-privileged-probe")
                        .header(
                                "Authorization",
                                "Bearer " + token(viewer)
                        )
        ).andExpect(status().isForbidden());

        mvc.perform(
                get("/api/admin/users")
        ).andExpect(status().isUnauthorized());

        mvc.perform(
                get("/api/admin/users")
                        .header(
                                "Authorization",
                                "Bearer invalid-test-token"
                        )
        ).andExpect(status().isUnauthorized());

        assertEquals(0L, deniedCount(viewer));

        assertEquals(
                before,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE action =
                            'PRIVILEGED_ACCESS_DENIED'
                        """,
                        Long.class
                )
        );
    }

    @Test
    void shouldCommitAdministrativeWorkerReadWithoutCopyingConfiguration()
            throws Exception {

        AppUser admin = user(UserRole.ADMIN);

        String workerId =
                "audit-read-" + UUID.randomUUID();

        UUID instanceId = UUID.randomUUID();

        Long registryId = jdbc.queryForObject(
                """
                INSERT INTO workers (
                    worker_id,
                    instance_id,
                    worker_name,
                    status,
                    software_version,
                    max_concurrent_jobs,
                    active_jobs,
                    heartbeat_interval_seconds,
                    supported_job_types
                )
                VALUES (
                    ?, ?,
                    'Privileged Audit Worker Test',
                    'ONLINE',
                    'test-1.0',
                    2,
                    0,
                    60,
                    CAST(? AS jsonb)
                )
                RETURNING id
                """,
                Long.class,
                workerId,
                instanceId,
                "[\"SIMULATION\"]"
        );

        assertNotNull(registryId);

        try {

            String before = jdbc.queryForObject(
                    """
                    SELECT to_jsonb(w)::text
                    FROM workers w
                    WHERE id = ?
                    """,
                    String.class,
                    registryId
            );

            String bearer = token(admin);

            mvc.perform(
                    get("/api/admin/workers/{id}", workerId)
                            .header(
                                    "Authorization",
                                    "Bearer " + bearer
                            )
            )
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.workerId")
                            .value(workerId))
                    .andExpect(jsonPath("$.instanceId")
                            .value(instanceId.toString()))
                    .andExpect(jsonPath("$.status")
                            .value("ONLINE"))
                    .andExpect(jsonPath("$.activeJobs")
                            .value(0));

            assertFalse(
                    TransactionSynchronizationManager
                            .isActualTransactionActive()
            );

            assertEquals(
                    1L,
                    jdbc.queryForObject(
                            """
                            SELECT COUNT(*)
                            FROM audit_logs
                            WHERE actor_user_id = ?
                              AND actor_type = 'USER'
                              AND actor_identifier = ?
                              AND action =
                                  'WORKER_DETAILS_ACCESSED'
                              AND resource_type = 'WORKER'
                              AND resource_id = ?
                              AND outcome = 'SUCCESS'
                              AND previous_state IS NULL
                              AND new_state IS NULL
                              AND metadata = '{}'::jsonb
                            """,
                            Long.class,
                            admin.getId(),
                            "user:" + admin.getId(),
                            registryId.toString()
                    )
            );

            String stored = jdbc.queryForObject(
                    """
                    SELECT to_jsonb(a)::text
                    FROM audit_logs a
                    WHERE actor_user_id = ?
                      AND action = 'WORKER_DETAILS_ACCESSED'
                    """,
                    String.class,
                    admin.getId()
            );

            assertNotNull(stored);
            assertFalse(stored.contains(bearer));
            assertFalse(stored.contains(workerId));
            assertFalse(stored.contains(instanceId.toString()));
            assertFalse(stored.contains("test-1.0"));
            assertFalse(stored.contains("SIMULATION"));

            assertEquals(
                    before,
                    jdbc.queryForObject(
                            """
                            SELECT to_jsonb(w)::text
                            FROM workers w
                            WHERE id = ?
                            """,
                            String.class,
                            registryId
                    )
            );

            assertEquals(0L, deniedCount(admin));

        } finally {

            requireTestDatabase();

            assertEquals(
                    1,
                    jdbc.update(
                            """
                            DELETE FROM workers
                            WHERE id = ?
                              AND worker_id = ?
                              AND instance_id = ?
                              AND worker_name =
                                  'Privileged Audit Worker Test'
                            """,
                            registryId,
                            workerId,
                            instanceId
                    )
            );
        }
    }

    @Test
    void shouldPreventWorkerReadSuccessAuditForMissingAndDeniedRequests()
            throws Exception {

        AppUser admin = user(UserRole.ADMIN);
        AppUser viewer = user(UserRole.VIEWER);

        String missing =
                "missing-" + UUID.randomUUID();

        mvc.perform(
                get("/api/admin/workers/{id}", missing)
                        .header(
                                "Authorization",
                                "Bearer " + token(admin)
                        )
        ).andExpect(status().isNotFound());

        /*
         * Stale ADMIN authority reaches the service.
         * The current account role must still cause 403.
         */
        mvc.perform(
                get("/api/admin/workers/{id}", missing)
                        .with(
                                jwt()
                                        .jwt(t -> t.subject(
                                                viewer.getId()
                                                        .toString()
                                        ))
                                        .authorities(
                                                new SimpleGrantedAuthority(
                                                        "ROLE_ADMIN"
                                                )
                                        )
                        )
        ).andExpect(status().isForbidden());

        assertEquals(0L, deniedCount(admin));
        assertEquals(1L, deniedCount(viewer));

        assertDenial(viewer, "WORKER_DETAILS");

        assertEquals(
                0L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE actor_user_id IN (?, ?)
                          AND action = 'WORKER_DETAILS_ACCESSED'
                          AND outcome = 'SUCCESS'
                        """,
                        Long.class,
                        admin.getId(),
                        viewer.getId()
                )
        );
    }

    @Test
    void shouldAuditEveryRecognizedPrivilegedRouteExactlyOnce()
            throws Exception {

        AppUser viewer = user(UserRole.VIEWER);

        String bearer = token(viewer);

        String executionId =
                UUID.randomUUID().toString();

        String workflowId =
                UUID.randomUUID().toString();

        String[][] routes = {

                {"GET", "/api/admin/audit-logs",
                        "AUDIT_LIST"},

                {"GET", "/api/admin/audit-logs/"
                        + UUID.randomUUID(), "AUDIT_DETAILS"},

                {"GET", "/api/admin/users",
                        "ACCOUNT_LIST"},

                {"GET", "/api/admin/users/123",
                        "ACCOUNT_DETAILS"},

                {"PUT", "/api/admin/users/123/access",
                        "ACCOUNT_ACCESS_UPDATE"},

                {"GET", "/api/admin/workers/audit-probe",
                        "WORKER_DETAILS"},

                {"POST", "/api/admin/workers/audit-probe/drain",
                        "WORKER_DRAIN"},

                {"POST", "/api/jobs",
                        "JOB_CREATE"},

                {"PUT", "/api/jobs/123",
                        "JOB_UPDATE"},

                {"POST", "/api/jobs/123/activate",
                        "JOB_ACTIVATE"},

                {"POST", "/api/jobs/123/pause",
                        "JOB_PAUSE"},

                {"POST", "/api/jobs/123/resume",
                        "JOB_RESUME"},

                {"POST", "/api/jobs/123/archive",
                        "JOB_ARCHIVE"},

                {"POST", "/api/jobs/123/executions",
                        "EXECUTION_CREATE"},

                {"POST", "/api/executions/" + executionId
                        + "/cancel", "EXECUTION_CANCEL"},

                {"POST", "/api/executions/" + executionId
                        + "/retry", "EXECUTION_RETRY"},

                {"POST", "/api/admin/jobs/123/executions/cancel",
                        "EXECUTION_BATCH_CANCEL"},

                {"POST", "/api/dead-letters/" + executionId
                        + "/replay", "DEAD_LETTER_REPLAY"},

                {"POST", "/api/jobs/123/schedules",
                        "SCHEDULE_CREATE"},

                {"PUT", "/api/schedules/123",
                        "SCHEDULE_UPDATE"},

                {"POST", "/api/schedules/123/pause",
                        "SCHEDULE_PAUSE"},

                {"POST", "/api/schedules/123/resume",
                        "SCHEDULE_RESUME"},

                {"POST", "/api/schedules/123/cancel",
                        "SCHEDULE_CANCEL"},

                {"POST", "/api/dependencies",
                        "DEPENDENCY_CREATE"},

                {"PUT", "/api/dependencies/123",
                        "DEPENDENCY_UPDATE"},

                {"POST", "/api/workflows",
                        "WORKFLOW_CREATE"},

                {"POST", "/api/workflows/" + workflowId
                        + "/cancel", "WORKFLOW_CANCEL"}
        };

        assertEquals(27, routes.length);

        long expectedCount = 0;

        for (String[] route : routes) {

            var request = switch (route[0]) {

                case "GET" -> get(route[1]);

                case "POST" -> post(route[1])
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}");

                case "PUT" -> put(route[1])
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}");

                default -> throw new IllegalStateException(
                        "Unsupported test method"
                );
            };

            mvc.perform(
                    request.header(
                            "Authorization",
                            "Bearer " + bearer
                    )
            ).andExpect(status().isForbidden());

            expectedCount++;

            assertEquals(
                    expectedCount,
                    deniedCount(viewer),
                    route[2]
            );

            assertDenial(viewer, route[2]);
        }

        assertEquals(27L, deniedCount(viewer));

        assertEquals(
                0L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE actor_user_id = ?
                          AND outcome = 'SUCCESS'
                        """,
                        Long.class,
                        viewer.getId()
                )
        );
    }

    @Test
    void shouldPreserveForbiddenResponseWhenDenialAuditPersistenceFails()
            throws Exception {

        AppUser viewer = user(UserRole.VIEWER);

        requireTestDatabase();

        assertFalse(
                TransactionSynchronizationManager
                        .isActualTransactionActive()
        );

        String constraint =
                "test_privileged_denial_rejection";

        assertEquals(
                0L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM pg_constraint
                        WHERE conrelid = 'audit_logs'::regclass
                          AND conname = ?
                        """,
                        Long.class,
                        constraint
                )
        );

        /*
         * Deliberately reject only this test actor's
         * denial audit. Existing records and other actors
         * are not targeted by the temporary constraint.
         */
        jdbc.execute(
                """
                ALTER TABLE audit_logs
                ADD CONSTRAINT test_privileged_denial_rejection
                CHECK (
                    action <> 'PRIVILEGED_ACCESS_DENIED'
                    OR actor_user_id IS DISTINCT FROM %d
                )
                """.formatted(viewer.getId())
        );

        try {

            mvc.perform(
                    get("/api/admin/users")
                            .header(
                                    "Authorization",
                                    "Bearer " + token(viewer)
                            )
            ).andExpect(status().isForbidden());

            assertEquals(0L, deniedCount(viewer));

            assertFalse(
                    TransactionSynchronizationManager
                            .isActualTransactionActive()
            );

        } finally {

            requireTestDatabase();

            jdbc.execute(
                    """
                    ALTER TABLE audit_logs
                    DROP CONSTRAINT test_privileged_denial_rejection
                    """
            );
        }

        /*
         * Repeat the same denied operation after restoring
         * the schema. Auditing must recover without changing
         * the authorization outcome.
         */
        mvc.perform(
                get("/api/admin/users")
                        .header(
                                "Authorization",
                                "Bearer " + token(viewer)
                        )
        ).andExpect(status().isForbidden());

        assertEquals(1L, deniedCount(viewer));

        assertDenial(viewer, "ACCOUNT_LIST");

        assertEquals(
                0L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM pg_constraint
                        WHERE conname =
                            'test_privileged_denial_rejection'
                          AND conrelid = 'audit_logs'::regclass
                        """,
                        Long.class
                )
        );
    }
}
