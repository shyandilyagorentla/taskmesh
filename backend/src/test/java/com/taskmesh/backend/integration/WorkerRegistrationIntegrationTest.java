package com.taskmesh.backend.integration;

import com.taskmesh.backend.repository.WorkerRepository;
import com.taskmesh.common.domain.WorkerStatus;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import jakarta.servlet.Filter;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
class WorkerRegistrationIntegrationTest {

    private static final String URL =
            "/api/internal/workers/register";

    private static final String WORKER_A =
            "worker-test-a";

    private static final String WORKER_B =
            "worker-test-b";

    private static final String SECRET_A =
            "a".repeat(64);

    private static final String SECRET_B =
            "b".repeat(64);

    private static final String ID_HEADER =
            "X-TaskMesh-Worker-Id";

    private static final String SECRET_HEADER =
            "X-TaskMesh-Worker-Secret";

    @DynamicPropertySource
    static void credentials(
            DynamicPropertyRegistry registry
    ) {

        registry.add(
                "taskmesh.worker.registration.credentials",
                () -> WORKER_A + ":" + SECRET_A
                        + "," + WORKER_B + ":" + SECRET_B
        );
    }

    @Autowired
    private WebApplicationContext webApplicationContext;

    @Autowired
    @Qualifier("springSecurityFilterChain")
    private Filter securityFilterChain;

    private MockMvc mvc;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private WorkerRepository repository;

    @BeforeEach
    void initialize() {

        assertTestDatabase();

        mvc = MockMvcBuilders
                .webAppContextSetup(webApplicationContext)
                .addFilters(securityFilterChain)
                .build();

        assertEquals(
                0L,
                repository.count()
        );
    }

    @AfterEach
    void cleanup() {

        assertTestDatabase();

        jdbcTemplate.update(
                """
                DELETE FROM workers
                WHERE worker_id IN (?, ?)
                """,
                WORKER_A,
                WORKER_B
        );
    }

    private void assertTestDatabase() {

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );
    }

    private String body(
            String workerId,
            UUID instanceId,
            int capacity
    ) {

        return """
                {
                  "workerId": "%s",
                  "instanceId": "%s",
                  "workerName": "Integration Worker",
                  "hostname": "localhost",
                  "softwareVersion": "0.0.1",
                  "maxConcurrentJobs": %d,
                  "heartbeatIntervalSeconds": 10,
                  "supportedJobTypes": [
                    "SIMULATION",
                    "CHECKSUM"
                  ]
                }
                """.formatted(
                workerId,
                instanceId,
                capacity
        );
    }

    private MockHttpServletRequestBuilder request(
            String authenticatedWorker,
            String secret,
            String body
    ) {

        return post(URL)
                .header(ID_HEADER, authenticatedWorker)
                .header(SECRET_HEADER, secret)
                .contentType("application/json")
                .content(body);
    }

    private void registerA(UUID instanceId)
            throws Exception {

        mvc.perform(
                request(
                        WORKER_A,
                        SECRET_A,
                        body(WORKER_A, instanceId, 2)
                )
        ).andExpect(status().isOk());
    }

    @Test
    void shouldRegisterAuthenticatedWorker()
            throws Exception {

        UUID instanceId = UUID.randomUUID();

        mvc.perform(
                request(
                        WORKER_A,
                        SECRET_A,
                        body(WORKER_A, instanceId, 2)
                )
        )
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.workerId").value(WORKER_A))
        .andExpect(jsonPath("$.instanceId").value(
                instanceId.toString()
        ))
        .andExpect(jsonPath("$.status").value("REGISTERING"))
        .andExpect(jsonPath("$.maxConcurrentJobs").value(2))
        .andExpect(jsonPath("$.activeJobs").value(0))
        .andExpect(jsonPath("$.registeredAt").exists());

        var stored = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        assertEquals(instanceId, stored.getInstanceId());
        assertEquals(WorkerStatus.REGISTERING, stored.getStatus());
        assertEquals(0, stored.getActiveJobs());
        assertEquals(2, stored.getMaxConcurrentJobs());
        assertEquals(2, stored.getSupportedJobTypes().size());

        assertFalse(stored.hasAvailableCapacity());

        assertEquals(1L, repository.count());
    }

    @Test
    void shouldMakeIdenticalRegistrationIdempotent()
            throws Exception {

        UUID instanceId = UUID.randomUUID();

        registerA(instanceId);

        var original = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        registerA(instanceId);

        var repeated = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        assertEquals(original.getId(), repeated.getId());
        assertEquals(
                original.getVersion(),
                repeated.getVersion()
        );
        assertEquals(
                original.getRegisteredAt(),
                repeated.getRegisteredAt()
        );

        assertEquals(1L, repository.count());
    }

    @Test
    void shouldRejectDifferentInstanceForExistingWorker()
            throws Exception {

        UUID original = UUID.randomUUID();

        registerA(original);

        mvc.perform(
                request(
                        WORKER_A,
                        SECRET_A,
                        body(WORKER_A, UUID.randomUUID(), 2)
                )
        ).andExpect(status().isConflict());

        assertEquals(
                original,
                repository.findByWorkerId(WORKER_A)
                        .orElseThrow()
                        .getInstanceId()
        );

        assertEquals(1L, repository.count());
    }

    @Test
    void shouldRejectInstanceAlreadyOwnedByAnotherWorker()
            throws Exception {

        UUID instanceId = UUID.randomUUID();

        registerA(instanceId);

        mvc.perform(
                request(
                        WORKER_B,
                        SECRET_B,
                        body(WORKER_B, instanceId, 2)
                )
        ).andExpect(status().isConflict());

        assertTrue(
                repository.findByWorkerId(WORKER_B)
                        .isEmpty()
        );

        assertEquals(1L, repository.count());
    }

    @Test
    void shouldRejectChangedConfigurationForSameInstance()
            throws Exception {

        UUID instanceId = UUID.randomUUID();

        registerA(instanceId);

        mvc.perform(
                request(
                        WORKER_A,
                        SECRET_A,
                        body(WORKER_A, instanceId, 4)
                )
        ).andExpect(status().isConflict());

        assertEquals(
                2,
                repository.findByWorkerId(WORKER_A)
                        .orElseThrow()
                        .getMaxConcurrentJobs()
        );
    }

    @Test
    void shouldRejectMissingAndInvalidCredentials()
            throws Exception {

        String json = body(
                WORKER_A,
                UUID.randomUUID(),
                2
        );

        mvc.perform(
                post(URL)
                        .contentType("application/json")
                        .content(json)
        ).andExpect(status().isUnauthorized());

        mvc.perform(
                request(WORKER_A, SECRET_B, json)
        ).andExpect(status().isUnauthorized());

        mvc.perform(
                request("unknown-worker", SECRET_A, json)
        ).andExpect(status().isUnauthorized());

        assertEquals(0L, repository.count());
    }

    @Test
    void shouldPreventWorkerFromRegisteringOtherIdentity()
            throws Exception {

        mvc.perform(
                request(
                        WORKER_A,
                        SECRET_A,
                        body(WORKER_B, UUID.randomUUID(), 2)
                )
        ).andExpect(status().isForbidden());

        assertEquals(0L, repository.count());
    }

    @Test
    void shouldRejectInvalidRegistrationParameters()
            throws Exception {

        String invalidCapacity = body(
                WORKER_A,
                UUID.randomUUID(),
                65
        );

        mvc.perform(
                request(
                        WORKER_A,
                        SECRET_A,
                        invalidCapacity
                )
        ).andExpect(status().isBadRequest());

        String duplicateCapabilities = body(
                WORKER_A,
                UUID.randomUUID(),
                2
        ).replace(
                "\"CHECKSUM\"",
                "\"SIMULATION\""
        );

        mvc.perform(
                request(
                        WORKER_A,
                        SECRET_A,
                        duplicateCapabilities
                )
        ).andExpect(status().isBadRequest());

        assertEquals(0L, repository.count());
    }

    @Test
    void shouldKeepWorkerAndUserAuthenticationSeparate()
            throws Exception {

        mvc.perform(
                get("/api/users/me")
                        .header(ID_HEADER, WORKER_A)
                        .header(SECRET_HEADER, SECRET_A)
        ).andExpect(status().isUnauthorized());

        mvc.perform(
                post(URL)
                        .header(
                                "Authorization",
                                "Bearer not-a-worker-credential"
                        )
                        .contentType("application/json")
                        .content(
                                body(
                                        WORKER_A,
                                        UUID.randomUUID(),
                                        2
                                )
                        )
        ).andExpect(status().isUnauthorized());

        assertEquals(0L, repository.count());
    }

    @Test
    void shouldDenyUnimplementedInternalEndpoints()
            throws Exception {

        mvc.perform(
                get("/api/internal/workers")
                        .header(ID_HEADER, WORKER_A)
                        .header(SECRET_HEADER, SECRET_A)
        ).andExpect(status().isForbidden());
    }

    @Test
    void shouldHandleConcurrentIdenticalRegistrations()
            throws Exception {

        String json = body(
                WORKER_A,
                UUID.randomUUID(),
                2
        );

        CountDownLatch ready = new CountDownLatch(2);

        CountDownLatch start = new CountDownLatch(1);

        try (var executor =
                     Executors.newFixedThreadPool(2)) {

            java.util.concurrent.Callable<Integer> task =
                    () -> {

                        ready.countDown();

                        assertTrue(
                                start.await(
                                        5,
                                        TimeUnit.SECONDS
                                )
                        );

                        return mvc.perform(
                                request(
                                        WORKER_A,
                                        SECRET_A,
                                        json
                                )
                        ).andReturn()
                                .getResponse()
                                .getStatus();
                    };

            var first = executor.submit(task);
            var second = executor.submit(task);

            try {

                assertTrue(
                        ready.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                start.countDown();

                assertEquals(
                        200,
                        first.get(15, TimeUnit.SECONDS)
                );

                assertEquals(
                        200,
                        second.get(15, TimeUnit.SECONDS)
                );

            } finally {

                start.countDown();
            }
        }

        assertEquals(1L, repository.count());
    }

    private MockHttpServletRequestBuilder lifecycleRequest(
            String action,
            UUID instanceId
    ) {

        return post("/api/internal/workers/" + action)
                .header(ID_HEADER, WORKER_A)
                .header(SECRET_HEADER, SECRET_A)
                .contentType("application/json")
                .content(
                        """
                        {"instanceId": "%s"}
                        """.formatted(instanceId)
                );
    }

    private MockHttpServletRequestBuilder replacementRequest(
            UUID previousInstance,
            UUID replacementInstance,
            int capacity
    ) {

        return post("/api/internal/workers/replace")
                .header(ID_HEADER, WORKER_A)
                .header(SECRET_HEADER, SECRET_A)
                .header(
                        "X-TaskMesh-Previous-Instance-Id",
                        previousInstance.toString()
                )
                .contentType("application/json")
                .content(
                        body(
                                WORKER_A,
                                replacementInstance,
                                capacity
                        )
                );
    }

    @Test
    void shouldTransitionWorkerToOnlineIdempotently()
            throws Exception {

        UUID instanceId = UUID.randomUUID();

        registerA(instanceId);

        var original = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        mvc.perform(
                lifecycleRequest("ready", instanceId)
        )
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.status").value("ONLINE"));

        var online = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        assertEquals(WorkerStatus.ONLINE, online.getStatus());
        assertTrue(online.hasAvailableCapacity());
        assertNotNull(online.getLastHeartbeatAt());

        assertEquals(
                original.getVersion() + 1L,
                online.getVersion().longValue()
        );

        mvc.perform(
                lifecycleRequest("ready", instanceId)
        ).andExpect(status().isOk());

        var repeated = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        assertEquals(
                online.getVersion(),
                repeated.getVersion()
        );

        assertEquals(
                online.getLastHeartbeatAt(),
                repeated.getLastHeartbeatAt()
        );
    }

    @Test
    void shouldRejectLifecycleRequestsFromStaleInstance()
            throws Exception {

        UUID instanceId = UUID.randomUUID();

        registerA(instanceId);

        UUID staleInstance = UUID.randomUUID();

        mvc.perform(
                lifecycleRequest("ready", staleInstance)
        ).andExpect(status().isConflict());

        mvc.perform(
                lifecycleRequest("offline", staleInstance)
        ).andExpect(status().isConflict());

        var stored = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        assertEquals(instanceId, stored.getInstanceId());

        assertEquals(
                WorkerStatus.REGISTERING,
                stored.getStatus()
        );
    }

    @Test
    void shouldMarkIdleWorkerOfflineIdempotently()
            throws Exception {

        UUID instanceId = UUID.randomUUID();

        registerA(instanceId);

        mvc.perform(
                lifecycleRequest("ready", instanceId)
        ).andExpect(status().isOk());

        mvc.perform(
                lifecycleRequest("offline", instanceId)
        )
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.status").value("OFFLINE"));

        var offline = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        assertNotNull(offline.getDisconnectedAt());
        assertFalse(offline.hasAvailableCapacity());

        mvc.perform(
                lifecycleRequest("offline", instanceId)
        ).andExpect(status().isOk());

        var repeated = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        assertEquals(
                offline.getVersion(),
                repeated.getVersion()
        );

        assertEquals(
                offline.getDisconnectedAt(),
                repeated.getDisconnectedAt()
        );

        mvc.perform(
                lifecycleRequest("ready", instanceId)
        ).andExpect(status().isConflict());
    }


    @Test
    void shouldRetireIdleDrainingWorkerIdempotently()
            throws Exception {

        UUID instanceId = UUID.randomUUID();

        registerA(instanceId);

        mvc.perform(
                lifecycleRequest("ready", instanceId)
        ).andExpect(status().isOk());

        assertEquals(
                1,
                jdbcTemplate.update(
                        """
                        UPDATE workers
                        SET status = 'DRAINING',
                            version = version + 1
                        WHERE worker_id = ?
                        """,
                        WORKER_A
                )
        );

        var before = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        mvc.perform(
                lifecycleRequest(
                        "offline",
                        UUID.randomUUID()
                )
        ).andExpect(status().isConflict());

        mvc.perform(
                lifecycleRequest("offline", instanceId)
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status")
                        .value("OFFLINE"));

        var retired = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        assertEquals(
                WorkerStatus.OFFLINE,
                retired.getStatus()
        );

        assertEquals(
                before.getVersion() + 1,
                retired.getVersion()
        );

        assertEquals(
                instanceId,
                retired.getInstanceId()
        );

        assertNotNull(
                retired.getDisconnectedAt()
        );

        mvc.perform(
                lifecycleRequest("offline", instanceId)
        ).andExpect(status().isOk());

        var repeated = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        assertEquals(
                retired.getVersion(),
                repeated.getVersion()
        );

        assertEquals(
                retired.getDisconnectedAt(),
                repeated.getDisconnectedAt()
        );

        mvc.perform(
                lifecycleRequest("ready", instanceId)
        ).andExpect(status().isConflict());
    }

    @Test
    void shouldRejectShutdownWhileWorkerHasActiveJobs()
            throws Exception {

        UUID instanceId = UUID.randomUUID();

        registerA(instanceId);

        mvc.perform(
                lifecycleRequest("ready", instanceId)
        ).andExpect(status().isOk());

        jdbcTemplate.update(
                """
                UPDATE workers
                SET active_jobs = 1
                WHERE worker_id = ?
                """,
                WORKER_A
        );

        mvc.perform(
                lifecycleRequest("offline", instanceId)
        ).andExpect(status().isConflict());

        var stored = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        assertEquals(WorkerStatus.ONLINE, stored.getStatus());
        assertEquals(1, stored.getActiveJobs());
    }

    @Test
    void shouldRejectReplacementBeforeWorkerIsOffline()
            throws Exception {

        UUID original = UUID.randomUUID();

        registerA(original);

        UUID replacement = UUID.randomUUID();

        mvc.perform(
                replacementRequest(
                        original,
                        replacement,
                        2
                )
        ).andExpect(status().isConflict());

        mvc.perform(
                lifecycleRequest("ready", original)
        ).andExpect(status().isOk());

        mvc.perform(
                replacementRequest(
                        original,
                        replacement,
                        2
                )
        ).andExpect(status().isConflict());

        assertEquals(
                original,
                repository.findByWorkerId(WORKER_A)
                        .orElseThrow()
                        .getInstanceId()
        );
    }

    @Test
    void shouldReplaceOfflineWorkerAndFenceOldInstance()
            throws Exception {

        UUID original = UUID.randomUUID();

        registerA(original);

        mvc.perform(
                lifecycleRequest("offline", original)
        ).andExpect(status().isOk());

        var retired = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        UUID replacement = UUID.randomUUID();

        mvc.perform(
                replacementRequest(
                        original,
                        replacement,
                        3
                )
        )
        .andExpect(status().isOk())
        .andExpect(
                jsonPath("$.instanceId").value(
                        replacement.toString()
                )
        )
        .andExpect(
                jsonPath("$.status").value("REGISTERING")
        )
        .andExpect(
                jsonPath("$.maxConcurrentJobs").value(3)
        );

        var current = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        assertEquals(retired.getId(), current.getId());

        assertEquals(
                retired.getVersion() + 1L,
                current.getVersion().longValue()
        );

        assertEquals(replacement, current.getInstanceId());
        assertEquals(0, current.getActiveJobs());
        assertNull(current.getDisconnectedAt());
        assertNull(current.getLastHeartbeatAt());

        mvc.perform(
                lifecycleRequest("ready", original)
        ).andExpect(status().isConflict());

        mvc.perform(
                lifecycleRequest("offline", original)
        ).andExpect(status().isConflict());

        mvc.perform(
                request(
                        WORKER_A,
                        SECRET_A,
                        body(WORKER_A, original, 2)
                )
        ).andExpect(status().isConflict());

        mvc.perform(
                lifecycleRequest("ready", replacement)
        ).andExpect(status().isOk());

        assertEquals(1L, repository.count());

        assertEquals(
                WorkerStatus.ONLINE,
                repository.findByWorkerId(WORKER_A)
                        .orElseThrow()
                        .getStatus()
        );
    }

    @Test
    void shouldMakeReplacementRetryIdempotent()
            throws Exception {

        UUID original = UUID.randomUUID();
        UUID replacement = UUID.randomUUID();

        registerA(original);

        mvc.perform(
                lifecycleRequest("offline", original)
        ).andExpect(status().isOk());

        mvc.perform(
                replacementRequest(original, replacement, 2)
        ).andExpect(status().isOk());

        var first = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        mvc.perform(
                replacementRequest(original, replacement, 2)
        ).andExpect(status().isOk());

        var repeated = repository.findByWorkerId(
                WORKER_A
        ).orElseThrow();

        assertEquals(first.getId(), repeated.getId());
        assertEquals(first.getVersion(), repeated.getVersion());

        assertEquals(
                first.getRegisteredAt(),
                repeated.getRegisteredAt()
        );

        assertEquals(1L, repository.count());
    }

    @Test
    void shouldRejectReplacementWithIncorrectPreviousInstance()
            throws Exception {

        UUID original = UUID.randomUUID();

        registerA(original);

        mvc.perform(
                lifecycleRequest("offline", original)
        ).andExpect(status().isOk());

        mvc.perform(
                replacementRequest(
                        UUID.randomUUID(),
                        UUID.randomUUID(),
                        2
                )
        ).andExpect(status().isConflict());

        assertEquals(
                original,
                repository.findByWorkerId(WORKER_A)
                        .orElseThrow()
                        .getInstanceId()
        );
    }

    @Test
    void shouldRejectReplacementUsingAnotherWorkersInstance()
            throws Exception {

        UUID original = UUID.randomUUID();
        UUID workerBInstance = UUID.randomUUID();

        registerA(original);

        mvc.perform(
                request(
                        WORKER_B,
                        SECRET_B,
                        body(WORKER_B, workerBInstance, 2)
                )
        ).andExpect(status().isOk());

        mvc.perform(
                lifecycleRequest("offline", original)
        ).andExpect(status().isOk());

        mvc.perform(
                replacementRequest(
                        original,
                        workerBInstance,
                        2
                )
        ).andExpect(status().isConflict());

        assertEquals(
                original,
                repository.findByWorkerId(WORKER_A)
                        .orElseThrow()
                        .getInstanceId()
        );

        assertEquals(
                workerBInstance,
                repository.findByWorkerId(WORKER_B)
                        .orElseThrow()
                        .getInstanceId()
        );

        assertEquals(2L, repository.count());
    }
}
