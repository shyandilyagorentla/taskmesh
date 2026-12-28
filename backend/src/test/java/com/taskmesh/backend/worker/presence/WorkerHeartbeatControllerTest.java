package com.taskmesh.backend.worker.presence;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import com.taskmesh.backend.security.WorkerInternalSecurityConfig;

import jakarta.servlet.Filter;

import org.junit.jupiter.api.*;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

import org.springframework.core.env.MapPropertySource;

import org.springframework.dao.DataAccessResourceFailureException;

import org.springframework.http.MediaType;

import org.springframework.mock.web.MockServletContext;

import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;

import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.web.context.support.AnnotationConfigWebApplicationContext;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;

import java.util.Map;
import java.util.List;
import java.util.UUID;

import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import static com.taskmesh.backend.worker.presence
        .WorkerPresenceRedisRepository.UpdateResult.*;

class WorkerHeartbeatControllerTest {

    private static final String PATH =
            "/api/internal/workers/heartbeat";

    private static final String WORKER = "worker-1";

    private static final String SECRET = "a".repeat(64);

    private static final String SECOND_SECRET = "b".repeat(64);

    private static final String ID_HEADER =
            "X-TaskMesh-Worker-Id";

    private static final String SECRET_HEADER =
            "X-TaskMesh-Worker-Secret";

    private static final UUID INSTANCE_ID =
            UUID.fromString(
                    "7c92b133-6a75-4b41-8e63-74632c631760"
            );

    private static final String JSON = """
            {
                "heartbeatVersion": 1,
                "workerId": "worker-1",
                "workerInstanceId": "%s",
                "heartbeatSequence": 42,
                "maxConcurrentJobs": 4,
                "occupiedExecutionSlots": 1,
                "pendingResultCapacity": 8,
                "occupiedPendingResultSlots": 2,
                "acceptingWork": true
            }
            """.formatted(INSTANCE_ID);

    private static AnnotationConfigWebApplicationContext context;

    private static MockMvc mvc;

    private static WorkerHeartbeatService service;

    @Configuration(proxyBeanMethods = false)
    @EnableWebMvc
    @EnableWebSecurity
    @Import({
            WorkerInternalSecurityConfig.class,
            WorkerHeartbeatController.class
    })
    static class TestConfiguration {

        @Bean
        WorkerHeartbeatService workerHeartbeatService() {

            return mock(WorkerHeartbeatService.class);
        }
    }

    @BeforeAll
    static void startContext() {

        context = new AnnotationConfigWebApplicationContext();

        context.setServletContext(
                new MockServletContext()
        );

        context.getEnvironment()
                .getPropertySources()
                .addFirst(
                        new MapPropertySource(
                                "heartbeat-api-test",
                                Map.of(
                                        "taskmesh.worker.presence.enabled",
                                        "true",
                                        "taskmesh.worker.registration.credentials",
                                        WORKER + ":" + SECRET
                                                + ",worker-2:"
                                                + SECOND_SECRET
                                )
                        )
                );

        context.register(TestConfiguration.class);

        context.refresh();

        service = context.getBean(
                WorkerHeartbeatService.class
        );

        mvc = MockMvcBuilders
                .webAppContextSetup(context)
                .addFilters(
                        context.getBean(
                                "springSecurityFilterChain",
                                Filter.class
                        )
                )
                .build();
    }

    @AfterAll
    static void closeContext() {

        if (context != null) {

            context.close();
        }
    }

    @BeforeEach
    void resetService() {

        reset(service);
    }

    private WorkerPresenceSnapshot expectedSnapshot() {

        return new WorkerPresenceSnapshot(
                WORKER,
                INSTANCE_ID,
                42L,
                4,
                1,
                8,
                2,
                true
        );
    }

    private MockHttpServletRequestBuilder request(
            String json
    ) {

        return post(PATH)
                .contentType(MediaType.APPLICATION_JSON)
                .header(ID_HEADER, WORKER)
                .header(SECRET_HEADER, SECRET)
                .content(json);
    }


    @Test
    void shouldReturnIdentityBoundDrainNotification()
            throws Exception {

        when(service.receive(
                WORKER,
                expectedSnapshot()
        )).thenThrow(
                new WorkerHeartbeatService
                        .HeartbeatRejectedException(
                                WorkerHeartbeatService
                                        .RejectionReason
                                        .DRAINING_WORKER_ACCEPTING_WORK
                        )
        );

        mvc.perform(request(JSON))

                .andExpect(status().isConflict())

                .andExpect(header().string(
                        "Cache-Control",
                        "no-store"
                ))

                .andExpect(jsonPath("$.workerId")
                        .value(WORKER))

                .andExpect(jsonPath("$.workerInstanceId")
                        .value(INSTANCE_ID.toString()))

                .andExpect(jsonPath("$.heartbeatSequence")
                        .value(42))

                .andExpect(jsonPath("$.disposition")
                        .value("DRAIN_REQUIRED"));

        verify(service).receive(
                WORKER,
                expectedSnapshot()
        );
    }

    @Test
    void shouldNotSignalDrainForUnrelatedHeartbeatConflicts()
            throws Exception {

        for (var reason : List.of(
                WorkerHeartbeatService.RejectionReason
                        .STALE_INSTANCE,

                WorkerHeartbeatService.RejectionReason
                        .INVALID_WORKER_STATUS,

                WorkerHeartbeatService.RejectionReason
                        .CAPACITY_MISMATCH
        )) {

            org.mockito.Mockito.doThrow(
                    new WorkerHeartbeatService
                            .HeartbeatRejectedException(reason)
            ).when(service).receive(
                    WORKER,
                    expectedSnapshot()
            );

            mvc.perform(request(JSON))

                    .andExpect(status().isConflict())

                    .andExpect(content().string(""));
        }

        reset(service);

        when(service.receive(
                WORKER,
                expectedSnapshot()
        )).thenReturn(STALE);

        mvc.perform(request(JSON))

                .andExpect(status().isConflict())

                .andExpect(jsonPath("$.disposition")
                        .value("STALE"));
    }

    @Test
    void shouldAcceptAuthenticatedHeartbeat()
            throws Exception {

        when(service.receive(
                WORKER,
                expectedSnapshot()
        )).thenReturn(ACCEPTED);

        mvc.perform(request(JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.workerId")
                        .value(WORKER))
                .andExpect(jsonPath("$.workerInstanceId")
                        .value(INSTANCE_ID.toString()))
                .andExpect(jsonPath("$.heartbeatSequence")
                        .value(42))
                .andExpect(jsonPath("$.disposition")
                        .value("ACCEPTED"));

        verify(service).receive(
                WORKER,
                expectedSnapshot()
        );
    }

    @Test
    void shouldAcknowledgeIdenticalDuplicate()
            throws Exception {

        when(service.receive(
                WORKER,
                expectedSnapshot()
        )).thenReturn(DUPLICATE);

        mvc.perform(request(JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.disposition")
                        .value("DUPLICATE"));
    }

    @Test
    void shouldRejectMissingWrongAndDuplicateCredentials()
            throws Exception {

        mvc.perform(
                post(PATH)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(JSON)
        ).andExpect(status().isUnauthorized());

        mvc.perform(
                post(PATH)
                        .contentType(MediaType.APPLICATION_JSON)
                        .header(ID_HEADER, WORKER)
                        .header(SECRET_HEADER, SECOND_SECRET)
                        .content(JSON)
        ).andExpect(status().isUnauthorized());

        mvc.perform(
                request(JSON)
                        .header(SECRET_HEADER, SECRET)
        ).andExpect(status().isUnauthorized());

        verifyNoInteractions(service);
    }

    @Test
    void shouldRejectForeignWorkerIdentity()
            throws Exception {

        when(service.receive(
                eq("worker-2"),
                any()
        )).thenThrow(
                new SecurityException("Identity mismatch")
        );

        mvc.perform(
                post(PATH)
                        .contentType(MediaType.APPLICATION_JSON)
                        .header(ID_HEADER, "worker-2")
                        .header(SECRET_HEADER, SECOND_SECRET)
                        .content(JSON)
        ).andExpect(status().isForbidden());

        verify(service).receive(
                "worker-2",
                expectedSnapshot()
        );
    }

    @Test
    void shouldRejectUnregisteredWorker()
            throws Exception {

        when(service.receive(
                eq(WORKER),
                any()
        )).thenThrow(
                new SecurityException("Unknown worker")
        );

        mvc.perform(request(JSON))
                .andExpect(status().isForbidden());
    }

    @Test
    void shouldRejectMalformedDuplicateAndTrailingJson()
            throws Exception {

        for (String invalid : List.of(
                "",
                "null",
                "[]",
                "invalid",
                JSON + "{}",
                JSON.replace(
                        "\"heartbeatVersion\": 1,",
                        "\"heartbeatVersion\": 1,"
                                + "\"heartbeatVersion\": 1,"
                )
        )) {

            mvc.perform(request(invalid))
                    .andExpect(status().isBadRequest());
        }

        mvc.perform(
                request(JSON)
                        .content(new byte[]{
                                (byte) 0xC3,
                                (byte) 0x28
                        })
        ).andExpect(status().isBadRequest());

        verifyNoInteractions(service);
    }

    @Test
    void shouldRejectInvalidHeartbeatFields()
            throws Exception {

        for (String invalid : List.of(

                JSON.replace(
                        "\"heartbeatVersion\": 1,",
                        "\"heartbeatVersion\": 2,"
                ),

                JSON.replace(
                        "\"heartbeatVersion\": 1,",
                        "\"heartbeatVersion\": 1,"
                                + "\"extra\": true,"
                ),

                JSON.replace(
                        "\"heartbeatVersion\": 1,",
                        ""
                ),

                JSON.replace(
                        "\"heartbeatSequence\": 42",
                        "\"heartbeatSequence\": \"42\""
                ),

                JSON.replace(
                        "\"heartbeatSequence\": 42",
                        "\"heartbeatSequence\": 42.0"
                ),

                JSON.replace(
                        "\"heartbeatSequence\": 42",
                        "\"heartbeatSequence\": 0"
                ),

                JSON.replace(
                        "\"heartbeatSequence\": 42",
                        "\"heartbeatSequence\": 9223372036854775808"
                ),

                JSON.replace(
                        "\"maxConcurrentJobs\": 4",
                        "\"maxConcurrentJobs\": 65"
                ),

                JSON.replace(
                        "\"occupiedExecutionSlots\": 1",
                        "\"occupiedExecutionSlots\": 5"
                ),

                JSON.replace(
                        "\"pendingResultCapacity\": 8",
                        "\"pendingResultCapacity\": 0"
                ),

                JSON.replace(
                        "\"acceptingWork\": true",
                        "\"acceptingWork\": null"
                ),

                JSON.replace(
                        INSTANCE_ID.toString(),
                        INSTANCE_ID.toString().toUpperCase()
                )
        )) {

            mvc.perform(request(invalid))
                    .andExpect(status().isBadRequest());
        }

        verifyNoInteractions(service);
    }

    @Test
    void shouldPreserveStaleAndConflictDispositions()
            throws Exception {

        when(service.receive(
                eq(WORKER),
                any()
        )).thenReturn(STALE, CONFLICT);

        mvc.perform(request(JSON))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.disposition")
                        .value("STALE"));

        mvc.perform(request(JSON))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.disposition")
                        .value("CONFLICT"));
    }

    @Test
    void shouldRejectInvalidLifecycleAndIncarnation()
            throws Exception {

        for (var reason :
                WorkerHeartbeatService.RejectionReason.values()) {

            when(service.receive(
                    eq(WORKER),
                    any()
            )).thenThrow(
                    new WorkerHeartbeatService
                            .HeartbeatRejectedException(reason)
            );

            mvc.perform(request(JSON))
                    .andExpect(status().isConflict());
        }
    }

    @Test
    void shouldReturnUnavailableWhenInfrastructureFails()
            throws Exception {

        when(service.receive(
                eq(WORKER),
                any()
        )).thenThrow(
                new DataAccessResourceFailureException(
                        "Controlled infrastructure outage"
                )
        );

        mvc.perform(request(JSON))
                .andExpect(status().isServiceUnavailable());

        reset(service);

        when(service.receive(
                eq(WORKER),
                any()
        )).thenThrow(
                new IllegalStateException(
                        "Inconsistent presence state"
                )
        );

        mvc.perform(request(JSON))
                .andExpect(status().isServiceUnavailable());
    }

    @Test
    void shouldRejectOversizedRequest()
            throws Exception {

        mvc.perform(
                request(" ".repeat(4097))
        ).andExpect(status().is(413));

        verifyNoInteractions(service);
    }

    @Test
    void shouldRejectUnsupportedMediaTypeAndHttpMethod()
            throws Exception {

        mvc.perform(
                request(JSON)
                        .contentType(MediaType.TEXT_PLAIN)
        ).andExpect(status().isUnsupportedMediaType());

        mvc.perform(
                get(PATH)
                        .header(ID_HEADER, WORKER)
                        .header(SECRET_HEADER, SECRET)
        ).andExpect(status().isForbidden());

        verifyNoInteractions(service);
    }
}
