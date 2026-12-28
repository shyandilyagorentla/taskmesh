package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.repository.AppUserRepository;

import com.taskmesh.backend.security.JwtService;

import com.taskmesh.backend.worker.WorkerDrainService;
import com.taskmesh.backend.worker.WorkerLifecycleService;
import com.taskmesh.backend.worker.WorkerRegistrationRequest;
import com.taskmesh.backend.worker.WorkerRegistrationService;

import com.taskmesh.backend.execution.DistributedWorkerCapacityRepository;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.UserRole;

import jakarta.persistence.EntityManager;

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
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;

import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class WorkerDrainIntegrationTest {

    @Autowired
    private WebApplicationContext applicationContext;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private EntityManager entityManager;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JwtService jwtService;

    @Autowired
    private WorkerRegistrationService registration;

    @Autowired
    private WorkerLifecycleService lifecycle;

    @Autowired
    private WorkerDrainService drainService;

    @Autowired
    private DistributedWorkerCapacityRepository capacity;

    private MockMvc mvc;

    private AppUser admin;

    private String workerId;

    private UUID instanceId;

    private long workerRowId;

    private String endpoint;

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

        admin = user(UserRole.ADMIN);

        workerId = "drain-test-" + UUID.randomUUID();

        instanceId = UUID.randomUUID();

        var registered = registration.register(

                new WorkerRegistrationRequest(
                        workerId,

                        instanceId,

                        "Drain Integration Worker",

                        "localhost",

                        "0.0.1",

                        2,

                        10,

                        List.of(JobType.SIMULATION)
                )
        );

        workerRowId = registered.id();

        lifecycle.ready(
                workerId,
                instanceId
        );

        entityManager.clear();

        endpoint = "/api/admin/workers/" + workerId;

        assertEquals(
                "ONLINE",
                workerStatus()
        );
    }

    private AppUser user(UserRole role) {

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName("Drain Test User");

        user.setPasswordHash("test-only-password-hash");

        user.setRole(role);

        user.setEnabled(true);

        return users.saveAndFlush(user);
    }

    private String token(AppUser actor) {

        return jwtService
                .issueAccessToken(actor)
                .getTokenValue();
    }

    private long version() {

        return jdbc.queryForObject(
                "SELECT version FROM workers WHERE id = ?",

                Long.class,

                workerRowId
        );
    }

    private String workerStatus() {

        return jdbc.queryForObject(
                "SELECT status FROM workers WHERE id = ?",

                String.class,

                workerRowId
        );
    }

    private String workerSnapshot() {

        entityManager.flush();

        return jdbc.queryForObject(
                """
                SELECT to_jsonb(w)::text

                FROM workers w

                WHERE id = ?
                """,

                String.class,

                workerRowId
        );
    }

    private long auditCount() {

        entityManager.flush();

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)

                FROM audit_logs

                WHERE resource_type = 'WORKER'

                  AND resource_id = ?

                  AND action = 'WORKER_DRAINING'
                """,

                Long.class,

                Long.toString(workerRowId)
        );
    }

    private String body(
            UUID instance,
            long version
    ) {

        return """
                {
                    "expectedInstanceId": "%s",
                    "expectedVersion": %d
                }
                """.formatted(
                        instance,
                        version
                );
    }

    private ResultActions command(
            AppUser actor,
            UUID instance,
            long expectedVersion
    ) throws Exception {

        var request = post(endpoint + "/drain")

                .contentType(
                        MediaType.APPLICATION_JSON
                )

                .content(
                        body(
                                instance,
                                expectedVersion
                        )
                );

        if (actor != null) {

            request.header(
                    "Authorization",
                    "Bearer " + token(actor)
            );
        }

        return mvc.perform(request);
    }

    private void assertUnchanged(String before) {

        assertEquals(
                before,
                workerSnapshot()
        );

        assertEquals(
                0L,
                auditCount()
        );
    }

    @Test
    void shouldAllowAdministratorToReadAndDrainWorker()
            throws Exception {

        long original = version();

        mvc.perform(
                get(endpoint)

                        .header(
                                "Authorization",

                                "Bearer " + token(admin)
                        )
        )

                .andExpect(status().isOk())

                .andExpect(
                        jsonPath("$.instanceId")
                                .value(instanceId.toString())
                )

                .andExpect(
                        jsonPath("$.version")
                                .value(original)
                );

        command(
                admin,
                instanceId,
                original
        )

                .andExpect(status().isOk())

                .andExpect(
                        jsonPath("$.status")
                                .value("DRAINING")
                )

                .andExpect(
                        jsonPath("$.version")
                                .value(original + 1)
                )

                .andExpect(
                        jsonPath("$.activeJobs")
                                .value(0)
                );

        assertEquals("DRAINING", workerStatus());

        assertEquals(original + 1, version());

        assertEquals(1L, auditCount());

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)

                        FROM audit_logs

                        WHERE resource_type = 'WORKER'

                          AND resource_id = ?

                          AND actor_type = 'USER'

                          AND actor_user_id = ?

                          AND action = 'WORKER_DRAINING'

                          AND outcome = 'SUCCESS'

                          AND previous_state ->> 'status'
                              = 'ONLINE'

                          AND new_state ->> 'status'
                              = 'DRAINING'
                        """,

                        Long.class,

                        Long.toString(workerRowId),

                        admin.getId()
                )
        );
    }

    @Test
    void shouldRejectUnauthenticatedWorkerDrain()
            throws Exception {

        String before = workerSnapshot();

        mvc.perform(
                get(endpoint)
        ).andExpect(status().isUnauthorized());

        command(
                null,
                instanceId,
                version()
        ).andExpect(status().isUnauthorized());

        assertUnchanged(before);
    }

    @Test
    void shouldRejectNonAdministratorWorkerDrain()
            throws Exception {

        String before = workerSnapshot();

        for (UserRole role : List.of(
                UserRole.OPERATOR,
                UserRole.VIEWER
        )) {

            AppUser actor = user(role);

            mvc.perform(
                    get(endpoint)

                            .header(
                                    "Authorization",

                                    "Bearer " + token(actor)
                            )

            ).andExpect(status().isForbidden());

            command(
                    actor,
                    instanceId,
                    version()

            ).andExpect(status().isForbidden());
        }

        assertUnchanged(before);
    }

    @Test
    void shouldRejectStaleWorkerDrainVersion()
            throws Exception {

        String before = workerSnapshot();

        command(
                admin,
                instanceId,
                version() + 1
        )

                .andExpect(status().isConflict())

                .andExpect(
                        jsonPath("$.errorCode")
                                .value(
                                        "WORKER_VERSION_CONFLICT"
                                )
                );

        assertUnchanged(before);
    }

    @Test
    void shouldRejectWorkerDrainForDifferentInstance()
            throws Exception {

        String before = workerSnapshot();

        command(
                admin,
                UUID.randomUUID(),
                version()
        )

                .andExpect(status().isConflict())

                .andExpect(
                        jsonPath("$.errorCode")
                                .value(
                                        "WORKER_INSTANCE_CONFLICT"
                                )
                );

        assertUnchanged(before);
    }

    @Test
    void shouldRejectMalformedWorkerDrainRequests()
            throws Exception {

        String before = workerSnapshot();

        for (String payload : List.of(
                "{}",

                body(instanceId, -1),

                body(new UUID(0L, 0L), version()),

                """
                {
                    "expectedInstanceId": "invalid",
                    "expectedVersion": 0
                }
                """
        )) {

            mvc.perform(
                    post(endpoint + "/drain")

                            .header(
                                    "Authorization",

                                    "Bearer " + token(admin)
                            )

                            .contentType(
                                    MediaType.APPLICATION_JSON
                            )

                            .content(payload)

            ).andExpect(status().isBadRequest());
        }

        assertUnchanged(before);
    }

    @Test
    void shouldRejectDrainForRegisteringWorker()
            throws Exception {

        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers

                        SET status = 'REGISTERING'

                        WHERE id = ?
                        """,

                        workerRowId
                )
        );

        String before = workerSnapshot();

        command(
                admin,
                instanceId,
                version()
        )

                .andExpect(status().isConflict())

                .andExpect(
                        jsonPath("$.errorCode")
                                .value(
                                        "INVALID_WORKER_DRAIN_TRANSITION"
                                )
                );

        assertUnchanged(before);
    }

    @Test
    void shouldMakeRepeatedCurrentVersionDrainIdempotent()
            throws Exception {

        command(
                admin,
                instanceId,
                version()

        ).andExpect(status().isOk());

        long currentVersion = version();

        String before = workerSnapshot();

        command(
                admin,
                instanceId,
                currentVersion

        ).andExpect(status().isOk());

        assertEquals(
                before,
                workerSnapshot()
        );

        assertEquals(currentVersion, version());

        assertEquals(1L, auditCount());
    }

    @Test
    void shouldPreventNewCapacityReservationAfterDrain()
            throws Exception {

        command(
                admin,
                instanceId,
                version()

        ).andExpect(status().isOk());

        String before = workerSnapshot();

        assertFalse(
                capacity.tryReserve(
                        workerId,
                        instanceId,
                        JobType.SIMULATION
                )
        );

        assertEquals(
                before,
                workerSnapshot()
        );

        assertEquals(1L, auditCount());
    }

    @Test
    void shouldRejectUnknownWorkerDrain()
            throws Exception {

        String before = workerSnapshot();

        String unknown =
                "/api/admin/workers/missing-"
                        + UUID.randomUUID();

        mvc.perform(
                post(unknown + "/drain")

                        .header(
                                "Authorization",

                                "Bearer " + token(admin)
                        )

                        .contentType(
                                MediaType.APPLICATION_JSON
                        )

                        .content(
                                body(
                                        instanceId,
                                        version()
                                )
                        )
        )

                .andExpect(status().isNotFound())

                .andExpect(
                        jsonPath("$.errorCode")
                                .value("WORKER_NOT_FOUND")
                );

        assertUnchanged(before);
    }

    private void verifyStaleAdministratorAuthority(
            boolean disabled
    ) {

        long actorId = admin.getId();

        var previous =
                SecurityContextHolder.getContext();

        Jwt jwt = Jwt.withTokenValue(
                        "drain-authorization-test"
                )

                .header("alg", "none")

                .subject(
                        Long.toString(actorId)
                )

                .build();

        var authentication =
                new JwtAuthenticationToken(
                        jwt,

                        List.of(
                                new SimpleGrantedAuthority(
                                        "ROLE_ADMIN"
                                )
                        )
                );

        var context =
                SecurityContextHolder.createEmptyContext();

        context.setAuthentication(authentication);

        SecurityContextHolder.setContext(context);

        try {

            String sql = disabled

                    ? """
                      UPDATE app_users

                      SET enabled = FALSE,

                          version = version + 1

                      WHERE id = ?
                      """

                    : """
                      UPDATE app_users

                      SET role = 'OPERATOR',

                          version = version + 1

                      WHERE id = ?
                      """;

            assertEquals(
                    1,

                    jdbc.update(
                            sql,
                            actorId
                    )
            );

            String before = workerSnapshot();

            var rejected = assertThrows(
                    WorkerDrainService.DrainException.class,

                    () -> drainService.drain(
                            workerId,

                            new WorkerDrainService.DrainRequest(
                                    instanceId,
                                    version()
                            )
                    )
            );

            assertEquals(
                    "WORKER_DRAIN_ACCESS_DENIED",

                    rejected.getErrorCode()
            );

            assertUnchanged(before);

        } finally {

            SecurityContextHolder.setContext(previous);
        }
    }

    @Test
    void shouldRejectStaleAdministratorRoleForWorkerDrain() {

        verifyStaleAdministratorAuthority(false);
    }

    @Test
    void shouldRejectDisabledAdministratorForWorkerDrain() {

        verifyStaleAdministratorAuthority(true);
    }

    @Test
    void shouldReturnBoundedWorkerInventoryToAdministrator()
            throws Exception {

        String before = workerSnapshot();

        mvc.perform(
                get("/api/admin/workers")
                    .param("workerId", workerId)
                    .param("status", "ONLINE")
                    .param("page", "0")
                    .param("size", "1")
                    .header(
                        "Authorization",
                        "Bearer " + token(admin)
                    )
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(1))
                .andExpect(jsonPath("$.content[0].workerId").value(workerId))
                .andExpect(jsonPath("$.content[0].instanceId")
                        .value(instanceId.toString()))
                .andExpect(jsonPath("$.content[0].status").value("ONLINE"))
                .andExpect(jsonPath("$.content[0].maxConcurrentJobs").value(2))
                .andExpect(jsonPath("$.content[0].version").value(version()))
                .andExpect(jsonPath("$.hasNext").value(false))
                .andExpect(jsonPath("$.hasPrevious").value(false));

        assertUnchanged(before);
    }

    @Test
    void shouldRejectAnonymousWorkerInventory()
            throws Exception {

        mvc.perform(
                get("/api/admin/workers")
        ).andExpect(status().isUnauthorized());
    }

    @Test
    void shouldRejectNonAdministratorWorkerInventory()
            throws Exception {

        for (UserRole role : List.of(
                UserRole.OPERATOR,
                UserRole.VIEWER
        )) {
            AppUser actor = user(role);

            mvc.perform(
                    get("/api/admin/workers")
                        .header(
                            "Authorization",
                            "Bearer " + token(actor)
                        )
            ).andExpect(status().isForbidden());
        }
    }

    @Test
    void shouldRejectInvalidWorkerInventoryPagination()
            throws Exception {

        mvc.perform(
                get("/api/admin/workers")
                    .param("size", "101")
                    .header(
                        "Authorization",
                        "Bearer " + token(admin)
                    )
        ).andExpect(status().isBadRequest());

        mvc.perform(
                get("/api/admin/workers")
                    .param("page", "-1")
                    .header(
                        "Authorization",
                        "Bearer " + token(admin)
                    )
        ).andExpect(status().isBadRequest());
    }

    @Test
    void shouldReturnEmptyInventoryForNonMatchingStatus()
            throws Exception {

        String before = workerSnapshot();

        mvc.perform(
                get("/api/admin/workers")
                        .param("workerId", workerId)
                        .param("status", "OFFLINE")
                        .header(
                                "Authorization",
                                "Bearer " + token(admin)
                        )
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(0))
                .andExpect(jsonPath("$.hasNext").value(false));

        assertUnchanged(before);
    }

    @Test
    void shouldApplyWorkerInventoryOffsetWithoutMutatingWorker()
            throws Exception {

        String before = workerSnapshot();

        mvc.perform(
                get("/api/admin/workers")
                        .param("workerId", workerId)
                        .param("page", "1")
                        .param("size", "1")
                        .header(
                                "Authorization",
                                "Bearer " + token(admin)
                        )
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(0))
                .andExpect(jsonPath("$.page").value(1))
                .andExpect(jsonPath("$.hasNext").value(false))
                .andExpect(jsonPath("$.hasPrevious").value(true));

        assertUnchanged(before);
    }

    @Test
    void shouldReportOverdueHeartbeatWithoutChangingDurableStatus()
            throws Exception {

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE workers
                        SET registered_at =
                                statement_timestamp() - interval '2 minutes',
                            last_heartbeat_at =
                                statement_timestamp() - interval '1 minute'
                        WHERE id = ?
                        """,
                        workerRowId
                )
        );

        entityManager.clear();

        String before = workerSnapshot();

        mvc.perform(
                get("/api/admin/workers")
                        .param("workerId", workerId)
                        .header(
                                "Authorization",
                                "Bearer " + token(admin)
                        )
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(1))
                .andExpect(jsonPath("$.content[0].status").value("ONLINE"))
                .andExpect(
                        jsonPath("$.content[0].heartbeatOverdue")
                                .value(true)
                );

        assertUnchanged(before);
    }

    @Test
    void shouldNotCreateWorkerDetailAuditDuringInventoryReads()
            throws Exception {

        String sql = """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'WORKER'
                  AND resource_id = ?
                  AND action = 'WORKER_DETAILS_ACCESSED'
                """;

        Long before = jdbc.queryForObject(
                sql, Long.class, Long.toString(workerRowId)
        );

        for (int index = 0; index < 3; index++) {
            mvc.perform(
                    get("/api/admin/workers")
                            .param("workerId", workerId)
                            .header(
                                    "Authorization",
                                    "Bearer " + token(admin)
                            )
            ).andExpect(status().isOk());
        }

        entityManager.flush();

        Long after = jdbc.queryForObject(
                sql, Long.class, Long.toString(workerRowId)
        );

        assertEquals(before, after);
    }
}
