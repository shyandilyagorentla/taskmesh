package com.taskmesh.backend.integration;

import com.taskmesh.common.execution.WorkerExecutionResultCodec;
import com.taskmesh.common.execution.WorkerExecutionLogReceipt;
import com.taskmesh.common.execution.WorkerExecutionLogReceiptCodec;

import org.springframework.boot.test.web.server.LocalServerPort;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import java.time.Duration;

import org.junit.jupiter.api.AfterEach;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.ArrayList;
import java.util.List;

import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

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

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {"server.address=127.0.0.1", "taskmesh.worker.registration.credentials=result-http-worker:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"})
@ActiveProfiles("test")
class WorkerResultReceiptHttpIntegrationTest {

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

        String workerId = "result-http-worker";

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

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private WorkerResultReceiptService committedReceiptService;

    private Fixture committedFixture;

    private TransactionTemplate transaction() {

        var template = new TransactionTemplate(
                transactionManager
        );

        template.setTimeout(20);

        return template;
    }

    private Fixture createCommittedFixture() {

        // Never create committed test fixtures in
        // the development or production database.
        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        assertFalse(
                TransactionSynchronizationManager
                        .isActualTransactionActive()
        );

        committedFixture = transaction().execute(
                status -> ownedFixture()
        );

        assertNotNull(committedFixture);

        return committedFixture;
    }

    @AfterEach
    void removeCommittedFixture() {

        if (committedFixture == null) {

            return;
        }

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        var fixture = committedFixture;

        transaction().executeWithoutResult(status -> {

            Long jobId = jdbc.queryForObject(
                    """
                    SELECT job_id
                    FROM job_executions
                    WHERE id = ?
                    """,
                    Long.class,
                    fixture.executionRowId()
            );

            Long userId = jdbc.queryForObject(
                    """
                    SELECT created_by
                    FROM jobs
                    WHERE id = ?
                    """,
                    Long.class,
                    jobId
            );

            jdbc.update(
                    """
                    DELETE FROM execution_logs
                    WHERE execution_id = ?
                      AND attempt_id = ?
                    """,
                    fixture.executionRowId(),
                    fixture.attemptId()
            );

            jdbc.update(
                    """
                    DELETE FROM worker_result_inbox
                    WHERE attempt_id = ?
                    """,
                    fixture.attemptId()
            );

            jdbc.update(
                    """
                    DELETE FROM execution_leases
                    WHERE attempt_id = ?
                    """,
                    fixture.attemptId()
            );

            jdbc.update(
                    """
                    DELETE FROM execution_attempts
                    WHERE id = ?
                    """,
                    fixture.attemptId()
            );

            jdbc.update(
                    """
                    DELETE FROM worker_assignment_inbox
                    WHERE event_id = ?
                    """,
                    fixture.assignmentId()
            );

            jdbc.update(
                    """
                    DELETE FROM job_executions
                    WHERE id = ?
                    """,
                    fixture.executionRowId()
            );

            jdbc.update(
                    """
                    DELETE FROM workers
                    WHERE id = ?
                    """,
                    fixture.workerRegistryId()
            );

            jdbc.update(
                    "DELETE FROM jobs WHERE id = ?",
                    jobId
            );

            jdbc.update(
                    "DELETE FROM app_users WHERE id = ?",
                    userId
            );
        });

        committedFixture = null;
    }

    private <T> List<T> concurrently(
            List<Callable<T>> operations
    ) throws Exception {

        var ready = new CountDownLatch(
                operations.size()
        );

        var start = new CountDownLatch(1);

        var executor =
                Executors.newVirtualThreadPerTaskExecutor();

        try {

            var futures = operations.stream()
                    .map(operation ->
                            executor.submit(() -> {

                                ready.countDown();

                                if (!start.await(
                                        5,
                                        TimeUnit.SECONDS
                                )) {

                                    throw new IllegalStateException(
                                            "Concurrent test start timed out"
                                    );
                                }

                                assertFalse(
                                        TransactionSynchronizationManager
                                                .isActualTransactionActive()
                                );

                                return operation.call();
                            })
                    )
                    .toList();

            assertTrue(
                    ready.await(
                            5,
                            TimeUnit.SECONDS
                    )
            );

            start.countDown();

            List<T> results = new ArrayList<>();

            for (var future : futures) {

                results.add(
                        future.get(
                                20,
                                TimeUnit.SECONDS
                        )
                );
            }

            return results;

        } finally {

            start.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            10,
                            TimeUnit.SECONDS
                    )
            );
        }
    }

    @LocalServerPort
    private int port;

    private static final String HTTP_WORKER =
            "result-http-worker";

    private static final String HTTP_SECRET =
            "a".repeat(64);

    private final WorkerExecutionResultCodec httpCodec =
            new WorkerExecutionResultCodec();

    private final tools.jackson.databind.json.JsonMapper httpMapper =
            tools.jackson.databind.json.JsonMapper
                    .builder()
                    .build();

    private HttpClient httpClient() {

        return HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .followRedirects(HttpClient.Redirect.NEVER)
                .version(HttpClient.Version.HTTP_1_1)
                .build();
    }

    private HttpResponse<byte[]> send(
            HttpClient client,
            WorkerExecutionResult report,
            String secret
    ) throws Exception {

        var request = HttpRequest.newBuilder(
                        URI.create(
                                "http://127.0.0.1:"
                                + port
                                + "/api/internal/workers/results/receipt"
                        )
                )
                .timeout(Duration.ofSeconds(10))
                .header(
                        "Content-Type",
                        "application/json"
                )
                .header(
                        "Accept",
                        "application/json"
                )
                .header(
                        "X-TaskMesh-Worker-Id",
                        HTTP_WORKER
                )
                .header(
                        "X-TaskMesh-Worker-Secret",
                        secret
                )
                .POST(
                        HttpRequest.BodyPublishers
                                .ofByteArray(
                                        httpCodec.encode(report)
                                )
                )
                .build();

        return client.send(
                request,
                HttpResponse.BodyHandlers.ofByteArray()
        );
    }

    private Map<?, ?> acknowledgement(
            HttpResponse<byte[]> response,
            WorkerExecutionResult report
    ) {

        assertEquals(
                200,
                response.statusCode()
        );

        Map<?, ?> fields = httpMapper.readValue(
                response.body(),
                Map.class
        );

        assertEquals(
                4,
                fields.size()
        );

        assertEquals(
                report.reportId().toString(),
                fields.get("reportId")
        );

        assertEquals(
                report.workerId(),
                fields.get("workerId")
        );

        assertEquals(
                report.workerInstanceId().toString(),
                fields.get("workerInstanceId")
        );

        return fields;
    }

    @Test
    void shouldAcknowledgeHttpReceiptOnlyAfterCommit()
            throws Exception {

        var fixture = createCommittedFixture();

        var report = report(fixture);

        try (var client = httpClient()) {

            var unauthorized = send(
                    client,
                    report,
                    "b".repeat(64)
            );

            assertEquals(
                    401,
                    unauthorized.statusCode()
            );

            assertEquals(
                    0,
                    receiptCount(fixture)
            );

            var response = send(
                    client,
                    report,
                    HTTP_SECRET
            );

            assertEquals(
                    "DURABLY_RECEIVED",
                    acknowledgement(response, report)
                            .get("disposition")
            );

            // The HTTP response has returned.
            // Verify visibility in an independent
            // database transaction.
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

            assertEquals(
                    1,
                    receiptCount(fixture)
            );

            var retry = send(
                    client,
                    report,
                    HTTP_SECRET
            );

            assertEquals(
                    "DURABLE_DUPLICATE",
                    acknowledgement(retry, report)
                            .get("disposition")
            );

            assertEquals(
                    1,
                    receiptCount(fixture)
            );

            assertEquals(
                    "RUNNING",
                    jdbc.queryForObject(
                            """
                            SELECT status
                            FROM job_executions
                            WHERE id = ?
                            """,
                            String.class,
                            fixture.executionRowId()
                    )
            );
        }
    }

    @Test
    void shouldHandleEightConcurrentHttpRetries()
            throws Exception {

        var fixture = createCommittedFixture();

        var report = report(fixture);

        try (var client = httpClient()) {

            List<Callable<String>> operations =
                    new ArrayList<>();

            for (int i = 0; i < 8; i++) {

                operations.add(() -> {

                    var response = send(
                            client,
                            report,
                            HTTP_SECRET
                    );

                    return acknowledgement(
                            response,
                            report
                    ).get("disposition").toString();
                });
            }

            var results = concurrently(operations);

            assertEquals(
                    1L,
                    results.stream()
                            .filter(
                                    "DURABLY_RECEIVED"::equals
                            )
                            .count()
            );

            assertEquals(
                    7L,
                    results.stream()
                            .filter(
                                    "DURABLE_DUPLICATE"::equals
                            )
                            .count()
            );

            assertEquals(
                    1,
                    receiptCount(fixture)
            );

            assertEquals(
                    report.reportId(),
                    jdbc.queryForObject(
                            """
                            SELECT report_id
                            FROM worker_result_inbox
                            WHERE attempt_id = ?
                            """,
                            UUID.class,
                            fixture.attemptId()
                    )
            );
        }
    }

    @Test
    void shouldRejectConcurrentConflictingHttpReports()
            throws Exception {

        var fixture = createCommittedFixture();

        var first = report(fixture);

        var second = report(fixture);

        assertNotEquals(
                first.reportId(),
                second.reportId()
        );

        try (var client = httpClient()) {

            List<Callable<HttpResponse<byte[]>>> operations =
                    List.of(
                            () -> send(
                                    client,
                                    first,
                                    HTTP_SECRET
                            ),
                            () -> send(
                                    client,
                                    second,
                                    HTTP_SECRET
                            )
                    );

            var responses = concurrently(operations);

            assertEquals(
                    1L,
                    responses.stream()
                            .filter(response ->
                                    response.statusCode() == 200
                            )
                            .count()
            );

            assertEquals(
                    1L,
                    responses.stream()
                            .filter(response ->
                                    response.statusCode() == 409
                            )
                            .count()
            );

            var accepted = responses.get(0).statusCode() == 200
                    ? first
                    : second;

            var rejected = responses.get(0).statusCode() == 200
                    ? second
                    : first;

            var acceptedResponse =
                    responses.get(0).statusCode() == 200
                            ? responses.get(0)
                            : responses.get(1);

            assertEquals(
                    "DURABLY_RECEIVED",
                    acknowledgement(
                            acceptedResponse,
                            accepted
                    ).get("disposition")
            );

            assertEquals(
                    1,
                    receiptCount(fixture)
            );

            assertEquals(
                    accepted.reportId(),
                    jdbc.queryForObject(
                            """
                            SELECT report_id
                            FROM worker_result_inbox
                            WHERE attempt_id = ?
                            """,
                            UUID.class,
                            fixture.attemptId()
                    )
            );

            assertEquals(
                    "DURABLE_DUPLICATE",
                    acknowledgement(
                            send(
                                    client,
                                    accepted,
                                    HTTP_SECRET
                            ),
                            accepted
                    ).get("disposition")
            );

            assertEquals(
                    409,
                    send(
                            client,
                            rejected,
                            HTTP_SECRET
                    ).statusCode()
            );

            assertEquals(
                    1,
                    receiptCount(fixture)
            );
        }
    }

    private final WorkerExecutionLogReceiptCodec logCodec =
            new WorkerExecutionLogReceiptCodec();

    private WorkerExecutionLogReceipt logRequest(
            WorkerExecutionResult report
    ) {

        return new WorkerExecutionLogReceipt(

                UUID.randomUUID(),
                report.assignmentEventId(),
                report.executionId(),
                report.jobId(),
                report.attemptId(),
                report.attemptNumber(),
                report.workerId(),
                report.workerInstanceId(),
                report.fencingToken(),
                report.executionVersion()
        );
    }

    private void bindDiagnosticOwnership(Fixture fixture) {

        transaction().executeWithoutResult(status -> {

            jdbc.update(
                    """
                    UPDATE job_executions
                    SET execution_engine = 'DISTRIBUTED'
                    WHERE id = ?
                    """,
                    fixture.executionRowId()
            );

            jdbc.update(
                    """
                    UPDATE execution_attempts
                    SET assignment_event_id = ?
                    WHERE id = ?
                    """,
                    fixture.assignmentId(),
                    fixture.attemptId()
            );
        });
    }

    private WorkerExecutionLogReceipt durableLogRequest(
            Fixture fixture
    ) {

        var report = report(fixture);

        assertEquals(
                DURABLY_RECEIVED,
                committedReceiptService.receive(
                        report.workerId(),
                        report
                )
        );

        bindDiagnosticOwnership(fixture);

        return logRequest(report);
    }

    private long logCount(Fixture fixture) {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM execution_logs
                WHERE execution_id = ?
                  AND attempt_id = ?
                """,
                Long.class,
                fixture.executionRowId(),
                fixture.attemptId()
        );
    }

    private HttpResponse<byte[]> sendLog(

            HttpClient client,

            byte[] body,

            String secret,

            boolean chunked

    ) throws Exception {

        var builder = HttpRequest.newBuilder(
                URI.create(
                        "http://127.0.0.1:"
                        + port
                        + WorkerExecutionLogReceipt.PATH
                )
        )
        .timeout(Duration.ofSeconds(10))
        .header("Content-Type", "application/json")
        .header("Accept", "application/json");

        if (secret != null) {

            builder.header(
                    "X-TaskMesh-Worker-Id",
                    HTTP_WORKER
            );

            builder.header(
                    "X-TaskMesh-Worker-Secret",
                    secret
            );
        }

        var publisher = chunked

                ? HttpRequest.BodyPublishers.ofInputStream(
                        () -> new java.io.ByteArrayInputStream(body)
                )

                : HttpRequest.BodyPublishers.ofByteArray(body);

        return client.send(
                builder.POST(publisher).build(),
                HttpResponse.BodyHandlers.ofByteArray()
        );
    }

    @Test
    void shouldAcknowledgeWorkerLogsOnlyAfterDurablePersistence()
            throws Exception {

        var fixture = createCommittedFixture();

        var request = durableLogRequest(fixture);

        try (var client = httpClient()) {

            var first = sendLog(
                    client,
                    logCodec.encode(request),
                    HTTP_SECRET,
                    false
            );

            assertEquals(200, first.statusCode());

            var ack = logCodec.decodeAcknowledgment(
                    first.body(),
                    request.batchId()
            );

            assertEquals(
                    WorkerExecutionLogReceipt.Disposition
                            .DURABLY_RECEIVED,
                    ack.disposition()
            );

            assertEquals(
                    List.of(2L),
                    concurrently(
                            List.<Callable<Long>>of(
                                    () -> logCount(fixture)
                            )
                    )
            );

            var retry = sendLog(
                    client,
                    logCodec.encode(request),
                    HTTP_SECRET,
                    false
            );

            assertEquals(200, retry.statusCode());

            assertEquals(
                    WorkerExecutionLogReceipt.Disposition
                            .DURABLE_DUPLICATE,

                    logCodec.decodeAcknowledgment(
                            retry.body(),
                            request.batchId()
                    ).disposition()
            );

            assertEquals(2L, logCount(fixture));
        }
    }

    @Test
    void shouldRejectMissingAndInvalidWorkerLogCredentials()
            throws Exception {

        var fixture = createCommittedFixture();

        var request = durableLogRequest(fixture);

        try (var client = httpClient()) {

            for (String secret : new String[]{
                    null,
                    "b".repeat(64)
            }) {

                assertEquals(
                        401,
                        sendLog(
                                client,
                                logCodec.encode(request),
                                secret,
                                false
                        ).statusCode()
                );
            }

            assertEquals(0L, logCount(fixture));
        }
    }

    @Test
    void shouldRejectWorkerLogPrincipalAndFencingMismatch()
            throws Exception {

        var fixture = createCommittedFixture();

        var request = durableLogRequest(fixture);

        String valid = new String(
                logCodec.encode(request),
                java.nio.charset.StandardCharsets.UTF_8
        );

        try (var client = httpClient()) {

            for (String invalid : List.of(

                    valid.replace(
                            "\"workerId\":\"" + HTTP_WORKER + "\"",
                            "\"workerId\":\"unrelated-worker\""
                    ),

                    valid.replace(
                            "\"fencingToken\":" + request.fencingToken(),
                            "\"fencingToken\":" + (
                                    request.fencingToken() + 1
                            )
                    )
            )) {

                assertNotEquals(valid, invalid);

                assertEquals(
                        403,
                        sendLog(
                                client,
                                invalid.getBytes(
                                        java.nio.charset.StandardCharsets.UTF_8
                                ),
                                HTTP_SECRET,
                                false
                        ).statusCode()
                );
            }

            assertEquals(0L, logCount(fixture));
        }
    }

    @Test
    void shouldReturnRetryableResponseUntilResultReceiptExists()
            throws Exception {

        var fixture = createCommittedFixture();

        var report = report(fixture);

        bindDiagnosticOwnership(fixture);

        var request = logRequest(report);

        try (var client = httpClient()) {

            var response = sendLog(
                    client,
                    logCodec.encode(request),
                    HTTP_SECRET,
                    false
            );

            assertEquals(503, response.statusCode());

            assertEquals(0L, logCount(fixture));

            assertEquals(0, receiptCount(fixture));
        }
    }

    @Test
    void shouldRejectLogsForRejectedResultReceipt()
            throws Exception {

        var fixture = createCommittedFixture();

        var request = durableLogRequest(fixture);

        transaction().executeWithoutResult(status -> {

            jdbc.update(
                    """
                    UPDATE worker_result_inbox
                    SET status = 'REJECTED',
                        rejection_reason = 'CONTROLLED_TEST',
                        processed_at = CURRENT_TIMESTAMP,
                        updated_at = CURRENT_TIMESTAMP,
                        version = version + 1
                    WHERE attempt_id = ?
                    """,
                    fixture.attemptId()
            );
        });

        try (var client = httpClient()) {

            assertEquals(
                    409,
                    sendLog(
                            client,
                            logCodec.encode(request),
                            HTTP_SECRET,
                            false
                    ).statusCode()
            );

            assertEquals(0L, logCount(fixture));
        }
    }

    @Test
    void shouldRejectMalformedWorkerLogProtocolOverHttp()
            throws Exception {

        var fixture = createCommittedFixture();

        var request = durableLogRequest(fixture);

        String valid = new String(
                logCodec.encode(request),
                java.nio.charset.StandardCharsets.UTF_8
        );

        try (var client = httpClient()) {

            for (String invalid : List.of(

                    valid.replaceFirst(
                            "\\{",
                            "{\"logs\":[],"
                    ),

                    valid.replaceFirst(
                            "\\{",
                            "{\"jobId\":20,"
                    ),

                    valid + "{}",

                    "{}",

                    ""
            )) {

                assertEquals(
                        400,
                        sendLog(
                                client,
                                invalid.getBytes(
                                        java.nio.charset.StandardCharsets.UTF_8
                                ),
                                HTTP_SECRET,
                                false
                        ).statusCode()
                );
            }

            assertEquals(0L, logCount(fixture));
        }
    }

    @Test
    void shouldRejectOversizedFixedAndChunkedWorkerLogBodies()
            throws Exception {

        var fixture = createCommittedFixture();

        var request = durableLogRequest(fixture);

        byte[] oversized = new byte[
                WorkerExecutionLogReceipt.MAX_REQUEST_BYTES + 1
        ];

        java.util.Arrays.fill(
                oversized,
                (byte) 'x'
        );

        try (var client = httpClient()) {

            for (boolean chunked : new boolean[]{
                    false, true
            }) {

                assertEquals(
                        413,
                        sendLog(
                                client,
                                oversized,
                                HTTP_SECRET,
                                chunked
                        ).statusCode()
                );
            }

            assertEquals(0L, logCount(fixture));

            assertEquals(
                    200,
                    sendLog(
                            client,
                            logCodec.encode(request),
                            HTTP_SECRET,
                            false
                    ).statusCode()
            );

            assertEquals(2L, logCount(fixture));
        }
    }
}
