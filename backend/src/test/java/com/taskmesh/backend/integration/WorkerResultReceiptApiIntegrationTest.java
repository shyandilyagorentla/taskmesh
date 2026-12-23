package com.taskmesh.backend.integration;

import com.taskmesh.backend.execution.WorkerResultReceiptService;
import com.taskmesh.common.execution.HandlerExecutionOutcome;
import com.taskmesh.common.execution.JobHandlerResult;
import com.taskmesh.common.execution.JobHandlerException;
import com.taskmesh.common.execution.WorkerExecutionResult;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import static com.taskmesh.backend.execution.WorkerResultReceiptService.Disposition.*;

import com.taskmesh.backend.execution.WorkerResultReceiptService.ReceiptConflictException;
import com.taskmesh.backend.execution.WorkerResultReceiptService.OwnershipRejectedException;


import com.taskmesh.backend.execution.WorkerResultReceiptController;
import com.taskmesh.common.execution.WorkerExecutionResultCodec;

import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.http.MediaType;

import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;

import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.web.context.WebApplicationContext;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import static org.mockito.Mockito.*;

@SpringBootTest(properties = "taskmesh.worker.registration.credentials=result-api-worker:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa,result-api-other:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
@ActiveProfiles("test")
@Transactional
class WorkerResultReceiptApiIntegrationTest {

    @Autowired
    private WorkerResultReceiptService service;

    @Autowired
    private JdbcTemplate jdbc;

    private record Fixture(
            UUID assignmentId,
            long attemptId,
            long executionRowId,
            long workerRegistryId,
            UUID instanceId
    ) {}

    @BeforeEach
    void verifyTestDatabase() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );
    }

    private Fixture fixture() {

        UUID suffix = UUID.randomUUID();

        UUID instanceId = UUID.randomUUID();

        UUID assignmentId = UUID.randomUUID();

        String workerId = WORKER;

        Long userId = jdbc.queryForObject(
                """
                INSERT INTO app_users (
                    email,
                    full_name,
                    password_hash,
                    role,
                    enabled
                )
                VALUES (?, ?, ?, 'OPERATOR', false)
                RETURNING id
                """,
                Long.class,
                suffix + "@taskmesh-test.invalid",
                "Result Schema Test",
                "$2a$12$" + "a".repeat(53)
        );

        Long jobId = jdbc.queryForObject(
                """
                INSERT INTO jobs (
                    created_by,
                    name,
                    job_type,
                    status,
                    priority,
                    payload
                )
                VALUES (
                    ?, ?,
                    'SIMULATION',
                    'ACTIVE',
                    'NORMAL',
                    '{"durationMs":500}'::jsonb
                )
                RETURNING id
                """,
                Long.class,
                userId,
                "Result Schema " + suffix
        );

        Long workerRegistryId = jdbc.queryForObject(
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
                    metadata
                )
                VALUES (
                    ?, ?, ?,
                    'REGISTERING',
                    'test',
                    2,
                    0,
                    10,
                    '["SIMULATION"]'::jsonb,
                    '{}'::jsonb
                )
                RETURNING id
                """,
                Long.class,
                workerId,
                instanceId,
                "Result Schema Worker"
        );

        Long executionRowId = jdbc.queryForObject(
                """
                INSERT INTO job_executions (
                    job_id,
                    triggered_by,
                    trigger_type,
                    status,
                    job_type,
                    priority,
                    payload,
                    timeout_seconds,
                    max_retries,
                    retry_delay_seconds,
                    scheduled_at,
                    available_at,
                    queued_at,
                    started_at,
                    attempt_count,
                    version
                )
                VALUES (
                    ?, ?,
                    'MANUAL',
                    'RUNNING',
                    'SIMULATION',
                    'NORMAL',
                    '{"durationMs":500}'::jsonb,
                    300,
                    3,
                    10,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    1,
                    4
                )
                RETURNING id
                """,
                Long.class,
                jobId,
                userId
        );

        UUID executionId = jdbc.queryForObject(
                """
                SELECT execution_id
                FROM job_executions
                WHERE id = ?
                """,
                UUID.class,
                executionRowId
        );

        jdbc.update(
                """
                INSERT INTO worker_assignment_inbox (
                    event_id,
                    execution_id,
                    job_id,
                    worker_id,
                    worker_instance_id,
                    job_type,
                    expected_execution_version,
                    correlation_id,
                    occurred_at,
                    kafka_partition,
                    kafka_offset
                )
                VALUES (
                    ?, ?, ?, ?, ?,
                    'SIMULATION',
                    3,
                    ?,
                    CURRENT_TIMESTAMP,
                    0,
                    0
                )
                """,
                assignmentId,
                executionId,
                jobId,
                workerId,
                instanceId,
                assignmentId
        );

        Long attemptId = jdbc.queryForObject(
                """
                INSERT INTO execution_attempts (
                    execution_id,
                    worker_id,
                    worker_instance_id,
                    attempt_number,
                    status,
                    fencing_token,
                    started_at
                )
                VALUES (
                    ?, ?, ?,
                    1,
                    'RUNNING',
                    100,
                    CURRENT_TIMESTAMP
                )
                RETURNING id
                """,
                Long.class,
                executionRowId,
                workerRegistryId,
                instanceId
        );

        return new Fixture(
                assignmentId,
                attemptId,
                executionRowId,
                workerRegistryId,
                instanceId
        );
    }

    private Fixture ownedFixture() {

        var fixture = fixture();

        jdbc.update(
                """
                UPDATE workers
                SET status = 'BUSY',
                    active_jobs = 1,
                    last_heartbeat_at = CURRENT_TIMESTAMP
                WHERE id = ?
                """,
                fixture.workerRegistryId()
        );

        jdbc.update(
                """
                INSERT INTO execution_leases (
                    execution_id,
                    attempt_id,
                    worker_id,
                    worker_instance_id,
                    fencing_token,
                    acquired_at,
                    renewed_at,
                    expires_at
                )
                VALUES (
                    ?, ?, ?, ?, 100,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP + interval '5 minutes'
                )
                """,
                fixture.executionRowId(),
                fixture.attemptId(),
                fixture.workerRegistryId(),
                fixture.instanceId()
        );

        return fixture;
    }

    private HandlerExecutionOutcome success() {

        return HandlerExecutionOutcome.success(
                JobHandlerResult.success(
                        Map.of("completed", true)
                )
        );
    }

    private WorkerExecutionResult report(
            Fixture fixture
    ) {

        return report(
                fixture,
                UUID.randomUUID(),
                4L,
                100L,
                fixture.instanceId(),
                fixture.assignmentId(),
                success()
        );
    }

    private WorkerExecutionResult report(
            Fixture fixture,
            UUID reportId,
            long version,
            long token,
            UUID instanceId,
            UUID assignmentId,
            HandlerExecutionOutcome outcome
    ) {

        UUID executionId = jdbc.queryForObject(
                """
                SELECT execution_id
                FROM job_executions
                WHERE id = ?
                """,
                UUID.class,
                fixture.executionRowId()
        );

        Long jobId = jdbc.queryForObject(
                """
                SELECT job_id
                FROM job_executions
                WHERE id = ?
                """,
                Long.class,
                fixture.executionRowId()
        );

        String workerId = jdbc.queryForObject(
                """
                SELECT worker_id
                FROM workers
                WHERE id = ?
                """,
                String.class,
                fixture.workerRegistryId()
        );

        OffsetDateTime startedAt = jdbc.query(
                """
                SELECT started_at
                FROM execution_attempts
                WHERE id = ?
                """,
                (rs, rowNum) -> rs.getObject(
                        "started_at",
                        OffsetDateTime.class
                ),
                fixture.attemptId()
        ).getFirst();

        Instant started = startedAt.toInstant();

        return new WorkerExecutionResult(
                reportId,
                assignmentId,
                executionId,
                jobId,
                fixture.attemptId(),
                1,
                workerId,
                instanceId,
                token,
                version,
                started,
                started,
                outcome
        );
    }

    private int receiptCount(Fixture fixture) {

        return jdbc.queryForObject(
                """
                SELECT count(*)::integer
                FROM worker_result_inbox
                WHERE attempt_id = ?
                """,
                Integer.class,
                fixture.attemptId()
        );
    }

    private void revokeLease(Fixture fixture) {

        jdbc.update(
                """
                UPDATE execution_leases
                SET status = 'REVOKED',
                    released_at = CURRENT_TIMESTAMP,
                    release_reason = 'Controlled test revocation'
                WHERE attempt_id = ?
                """,
                fixture.attemptId()
        );
    }

    private static final String ENDPOINT =
            "/api/internal/workers/results/receipt";

    private static final String WORKER =
            "result-api-worker";

    private static final String OTHER_WORKER =
            "result-api-other";

    private static final String SECRET =
            "a".repeat(64);

    private static final String OTHER_SECRET =
            "b".repeat(64);

    private static final String ID_HEADER =
            "X-TaskMesh-Worker-Id";

    private static final String SECRET_HEADER =
            "X-TaskMesh-Worker-Secret";

    private final WorkerExecutionResultCodec codec =
            new WorkerExecutionResultCodec();

    @Autowired
    private WebApplicationContext context;

    private MockMvc mvc;

    @BeforeEach
    void configureMockMvc() {

        mvc = MockMvcBuilders
                .webAppContextSetup(context)
                .apply(springSecurity())
                .build();
    }

    private MockHttpServletRequestBuilder request(
            WorkerExecutionResult report
    ) {

        return post(ENDPOINT)
                .header(ID_HEADER, WORKER)
                .header(SECRET_HEADER, SECRET)
                .contentType(MediaType.APPLICATION_JSON)
                .content(codec.encode(report));
    }

    @Test
    void shouldAcknowledgeValidReportAndIdenticalRetry()
            throws Exception {

        var fixture = ownedFixture();

        var report = report(fixture);

        mvc.perform(request(report))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.reportId")
                        .value(report.reportId().toString()))
                .andExpect(jsonPath("$.workerId")
                        .value(WORKER))
                .andExpect(jsonPath("$.workerInstanceId")
                        .value(
                                fixture.instanceId().toString()
                        ))
                .andExpect(jsonPath("$.disposition")
                        .value("DURABLY_RECEIVED"));

        mvc.perform(request(report))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.disposition")
                        .value("DURABLE_DUPLICATE"));

        assertEquals(1, receiptCount(fixture));

        assertEquals(
                "PENDING",
                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM worker_result_inbox
                        WHERE report_id = ?
                        """,
                        String.class,
                        report.reportId()
                )
        );
    }

    @Test
    void shouldRejectMissingWorkerCredentials()
            throws Exception {

        var fixture = ownedFixture();

        mvc.perform(
                post(ENDPOINT)
                        .contentType(
                                MediaType.APPLICATION_JSON
                        )
                        .content(
                                codec.encode(report(fixture))
                        )
        ).andExpect(status().isUnauthorized());

        assertEquals(0, receiptCount(fixture));
    }

    @Test
    void shouldRejectIncorrectWorkerSecret()
            throws Exception {

        var fixture = ownedFixture();

        mvc.perform(
                post(ENDPOINT)
                        .header(ID_HEADER, WORKER)
                        .header(
                                SECRET_HEADER,
                                OTHER_SECRET
                        )
                        .contentType(
                                MediaType.APPLICATION_JSON
                        )
                        .content(
                                codec.encode(report(fixture))
                        )
        ).andExpect(status().isUnauthorized());

        assertEquals(0, receiptCount(fixture));
    }

    @Test
    void shouldRejectDuplicateCredentialHeaders()
            throws Exception {

        var fixture = ownedFixture();

        mvc.perform(
                post(ENDPOINT)
                        .header(ID_HEADER, WORKER)
                        .header(
                                SECRET_HEADER,
                                SECRET,
                                SECRET
                        )
                        .contentType(
                                MediaType.APPLICATION_JSON
                        )
                        .content(
                                codec.encode(report(fixture))
                        )
        ).andExpect(status().isUnauthorized());

        assertEquals(0, receiptCount(fixture));
    }

    @Test
    void shouldRejectAuthenticatedWorkerIdentityMismatch()
            throws Exception {

        var fixture = ownedFixture();

        mvc.perform(
                post(ENDPOINT)
                        .header(
                                ID_HEADER,
                                OTHER_WORKER
                        )
                        .header(
                                SECRET_HEADER,
                                OTHER_SECRET
                        )
                        .contentType(
                                MediaType.APPLICATION_JSON
                        )
                        .content(
                                codec.encode(report(fixture))
                        )
        ).andExpect(status().isForbidden());

        assertEquals(0, receiptCount(fixture));
    }

    @Test
    void shouldRejectMalformedJson()
            throws Exception {

        mvc.perform(
                post(ENDPOINT)
                        .header(ID_HEADER, WORKER)
                        .header(SECRET_HEADER, SECRET)
                        .contentType(
                                MediaType.APPLICATION_JSON
                        )
                        .content("not-json")
        ).andExpect(status().isBadRequest());

        mvc.perform(
                post(ENDPOINT)
                        .header(ID_HEADER, WORKER)
                        .header(SECRET_HEADER, SECRET)
                        .contentType(
                                MediaType.APPLICATION_JSON
                        )
                        .content("{}")
        ).andExpect(status().isBadRequest());
    }

    @Test
    void shouldRejectOversizedRequest()
            throws Exception {

        byte[] oversized = new byte[
                WorkerExecutionResultCodec
                        .MAX_REPORT_BYTES + 1
        ];

        mvc.perform(
                post(ENDPOINT)
                        .header(ID_HEADER, WORKER)
                        .header(SECRET_HEADER, SECRET)
                        .contentType(
                                MediaType.APPLICATION_JSON
                        )
                        .content(oversized)
        ).andExpect(status().is(413));
    }

    @Test
    void shouldRejectUnsupportedContentType()
            throws Exception {

        mvc.perform(
                post(ENDPOINT)
                        .header(ID_HEADER, WORKER)
                        .header(SECRET_HEADER, SECRET)
                        .contentType(MediaType.TEXT_PLAIN)
                        .content("{}")
        ).andExpect(
                status().isUnsupportedMediaType()
        );
    }

    @Test
    void shouldDenyNonPostRequests()
            throws Exception {

        mvc.perform(
                get(ENDPOINT)
                        .header(ID_HEADER, WORKER)
                        .header(SECRET_HEADER, SECRET)
        ).andExpect(status().isForbidden());
    }

    @Test
    void shouldReturnConflictForSecondReportOfSameAttempt()
            throws Exception {

        var fixture = ownedFixture();

        var first = report(fixture);

        var second = report(fixture);

        mvc.perform(request(first))
                .andExpect(status().isOk());

        mvc.perform(request(second))
                .andExpect(status().isConflict())
                .andExpect(content().string(""));

        assertEquals(1, receiptCount(fixture));
    }

    @Test
    void shouldReturnConflictForRevokedLease()
            throws Exception {

        var fixture = ownedFixture();

        revokeLease(fixture);

        mvc.perform(request(report(fixture)))
                .andExpect(status().isConflict())
                .andExpect(content().string(""));

        assertEquals(0, receiptCount(fixture));
    }

    @Test
    void shouldReturnServiceUnavailableForTransientPersistenceFailure()
            throws Exception {

        var fixture = ownedFixture();

        var report = report(fixture);

        var unavailable =
                mock(WorkerResultReceiptService.class);

        when(unavailable.receive(
                eq(WORKER),
                any(WorkerExecutionResult.class)
        )).thenThrow(
                new TransientDataAccessResourceException(
                        "Private database failure detail"
                )
        );

        var standalone = MockMvcBuilders
                .standaloneSetup(
                        new WorkerResultReceiptController(
                                unavailable
                        )
                )
                .build();

        standalone.perform(
                post(ENDPOINT)
                        .principal(
                                new UsernamePasswordAuthenticationToken(
                                        WORKER,
                                        null
                                )
                        )
                        .contentType(
                                MediaType.APPLICATION_JSON
                        )
                        .content(codec.encode(report))
        ).andExpect(status().isServiceUnavailable())
         .andExpect(content().string(""));

        assertEquals(0, receiptCount(fixture));
    }
}
