package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.security.JwtService;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.UserRole;

import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.EventJsonCodec;
import com.taskmesh.common.event.ExecutionAssignmentEvent;
import com.taskmesh.common.event.ExecutionAssignmentPayload;
import com.taskmesh.common.event.KafkaTopic;

import jakarta.servlet.Filter;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;

import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.transaction.annotation.Transactional;

import org.springframework.web.context.WebApplicationContext;

import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class AssignmentReceiptApiIntegrationTest {

    private static final String WORKER_ID =
            "receipt-http-test";

    private static final String SECRET =
            "c".repeat(64);

    private static final String PATH =
            "/api/internal/workers/assignments/receipt";

    private static final String TOPIC =
            KafkaTopic.ASSIGNMENTS.topicName();

    private final JsonMapper mapper =
            JsonMapper.builder().build();

    private final EventJsonCodec codec =
            new EventJsonCodec();

    @Autowired
    private WebApplicationContext context;

    @Autowired
    @Qualifier("springSecurityFilterChain")
    private Filter securityFilterChain;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AppUserRepository userRepository;

    @Autowired
    private JwtService jwtService;

    private MockMvc mvc;

    private UUID instanceId;

    private UUID executionId;

    @DynamicPropertySource
    static void credentials(
            DynamicPropertyRegistry registry
    ) {

        registry.add(
                "taskmesh.worker.registration.credentials",
                () -> WORKER_ID + ":" + SECRET
        );
    }

    @BeforeEach
    void initialize() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        mvc = MockMvcBuilders
                .webAppContextSetup(context)
                .addFilters(securityFilterChain)
                .build();

        instanceId = UUID.randomUUID();
        executionId = UUID.randomUUID();

        jdbc.update(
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
                    supported_job_types,
                    last_heartbeat_at
                )
                VALUES (
                    ?, ?,
                    'Receipt API Test Worker',
                    'ONLINE',
                    '0.0.1-SNAPSHOT',
                    2,
                    0,
                    10,
                    '["SIMULATION"]'::jsonb,
                    CURRENT_TIMESTAMP
                )
                """,
                WORKER_ID,
                instanceId
        );
    }

    private EventEnvelope event(
            String workerId,
            UUID instance
    ) {

        return ExecutionAssignmentEvent.create(
                new ExecutionAssignmentPayload(
                        executionId,
                        15L,
                        workerId,
                        instance,
                        JobType.SIMULATION,
                        3L
                ),
                Instant.parse(
                        "2026-12-23T00:00:00Z"
                )
        );
    }

    private EventEnvelope event() {

        return event(WORKER_ID, instanceId);
    }

    private String body(
            EventEnvelope event,
            long offset
    ) {

        return mapper.writeValueAsString(
                Map.of(
                        "topic", TOPIC,
                        "partitionKey", event.aggregateId(),
                        "partition", 0,
                        "offset", offset,
                        "eventJson", codec.encode(event)
                )
        );
    }

    private MockHttpServletRequestBuilder request(
            EventEnvelope event,
            long offset
    ) {

        return post(PATH)
                .header(
                        "X-TaskMesh-Worker-Id",
                        WORKER_ID
                )
                .header(
                        "X-TaskMesh-Worker-Secret",
                        SECRET
                )
                .contentType("application/json")
                .content(body(event, offset));
    }

    private long count() {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM worker_assignment_inbox
                WHERE worker_id = ?
                """,
                Long.class,
                WORKER_ID
        );
    }

    @Test
    void shouldConfirmObsoleteAssignmentWithMatchingIdentity()
            throws Exception {

        var event = event();

        mvc.perform(request(event, 10L))
                .andExpect(status().isOk())
                .andExpect(
                        jsonPath("$.eventId").value(
                                event.eventId().toString()
                        )
                )
                .andExpect(
                        jsonPath("$.workerId").value(
                                WORKER_ID
                        )
                )
                .andExpect(
                        jsonPath("$.workerInstanceId").value(
                                instanceId.toString()
                        )
                )
                .andExpect(
                        jsonPath("$.disposition").value(
                                "OBSOLETE_CONFIRMED"
                        )
                );

        assertEquals(1L, count());
    }

    @Test
    void shouldReturnDurableDuplicateForRepeatedReceipt()
            throws Exception {

        var event = event();

        mvc.perform(request(event, 10L))
                .andExpect(status().isOk());

        mvc.perform(request(event, 10L))
                .andExpect(status().isOk())
                .andExpect(
                        jsonPath("$.disposition").value(
                                "DURABLE_DUPLICATE"
                        )
                );

        assertEquals(1L, count());
    }

    @Test
    void shouldRejectMissingAndIncorrectWorkerCredentials()
            throws Exception {

        String body = body(event(), 10L);

        mvc.perform(
                post(PATH)
                        .contentType("application/json")
                        .content(body)
        ).andExpect(status().isUnauthorized());

        mvc.perform(
                post(PATH)
                        .header(
                                "X-TaskMesh-Worker-Id",
                                WORKER_ID
                        )
                        .header(
                                "X-TaskMesh-Worker-Secret",
                                "d".repeat(64)
                        )
                        .contentType("application/json")
                        .content(body)
        ).andExpect(status().isUnauthorized());

        assertEquals(0L, count());
    }

    @Test
    void shouldRejectAssignmentForAnotherWorker()
            throws Exception {

        var foreign = event(
                "another-worker",
                UUID.randomUUID()
        );

        mvc.perform(request(foreign, 10L))
                .andExpect(status().isForbidden());

        assertEquals(0L, count());
    }

    @Test
    void shouldRejectMalformedAssignmentWireFormat()
            throws Exception {

        String body = mapper.writeValueAsString(
                Map.of(
                        "topic", TOPIC,
                        "partitionKey", executionId.toString(),
                        "partition", 0,
                        "offset", 10L,
                        "eventJson", "invalid-json"
                )
        );

        mvc.perform(
                post(PATH)
                        .header(
                                "X-TaskMesh-Worker-Id",
                                WORKER_ID
                        )
                        .header(
                                "X-TaskMesh-Worker-Secret",
                                SECRET
                        )
                        .contentType("application/json")
                        .content(body)
        ).andExpect(status().isBadRequest());

        assertEquals(0L, count());
    }

    @Test
    void shouldRejectStaleWorkerInstance()
            throws Exception {

        var stale = event(
                WORKER_ID,
                UUID.randomUUID()
        );

        mvc.perform(request(stale, 10L))
                .andExpect(status().isConflict());

        assertEquals(0L, count());
    }

    @Test
    void shouldReturnUnavailableWhenWorkerIsNotReady()
            throws Exception {

        jdbc.update(
                """
                UPDATE workers
                SET status = 'REGISTERING'
                WHERE worker_id = ?
                """,
                WORKER_ID
        );

        mvc.perform(request(event(), 10L))
                .andExpect(
                        status().isServiceUnavailable()
                );

        assertEquals(0L, count());
    }

    @Test
    void shouldRejectDifferentEventAtOccupiedOffset()
            throws Exception {

        mvc.perform(request(event(), 10L))
                .andExpect(status().isOk());

        mvc.perform(request(event(), 10L))
                .andExpect(status().isConflict());

        assertEquals(1L, count());
    }

    @Test
    void shouldRejectValidManagementJwtAtWorkerEndpoint()
            throws Exception {

        var user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName("Receipt Security Test User");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(UserRole.ADMIN);
        user.setEnabled(true);

        user = userRepository.saveAndFlush(user);

        String token = jwtService
                .issueAccessToken(user)
                .getTokenValue();

        mvc.perform(
                post(PATH)
                        .header(
                                "Authorization",
                                "Bearer " + token
                        )
                        .contentType("application/json")
                        .content(body(event(), 10L))
        ).andExpect(status().isUnauthorized());

        assertEquals(0L, count());
    }
}
