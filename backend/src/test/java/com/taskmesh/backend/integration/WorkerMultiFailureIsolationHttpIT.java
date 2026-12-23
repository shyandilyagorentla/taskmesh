package com.taskmesh.backend.integration;

import com.taskmesh.common.execution.WorkerExecutionResultCodec;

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

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {"server.address=127.0.0.1", "taskmesh.worker.registration.credentials=result-http-worker:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa,result-http-worker-2:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"})
@ActiveProfiles("test")
class WorkerMultiFailureIsolationHttpIT {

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

        String workerId = fixtureWorkerId;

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

    private String fixtureWorkerId = "result-http-worker";

    private final List<Fixture> committedFixtures =
            new ArrayList<>();

    private static final String SECOND_WORKER =
            "result-http-worker-2";

    private static final String SECOND_SECRET =
            "b".repeat(64);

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

        committedFixtures.add(committedFixture);

        return committedFixture;
    }

    private void removeCommittedFixture() {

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
                                60,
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

    private void executeWorkerProbe(
            Fixture fixture,
            String backendUrl,
            boolean outageMode
    ) throws Exception {

        var identity = report(fixture);

        var leaseExpiresAt = jdbc.queryForObject(
                """
                SELECT expires_at
                FROM execution_leases
                WHERE attempt_id = ?
                """,
                java.time.OffsetDateTime.class,
                fixture.attemptId()
        ).toInstant();

        Integer timeout = jdbc.queryForObject(
                """
                SELECT timeout_seconds
                FROM job_executions
                WHERE id = ?
                """,
                Integer.class,
                fixture.executionRowId()
        );

        var root = java.nio.file.Path.of(
                System.getProperty("user.dir")
        ).toAbsolutePath().normalize();

        if (!java.nio.file.Files.isDirectory(
                root.resolve("worker")
        )) {

            root = root.getParent();
        }

        var classpathFile = root.resolve(
                "worker/target/live-result-probe-classpath.txt"
        );

        var probe = root.resolve(
                "scripts/WorkerLiveResultProbe.java"
        );

        assertTrue(
                java.nio.file.Files.isRegularFile(
                        classpathFile
                ),
                "Worker classpath must be prepared first"
        );

        assertTrue(
                java.nio.file.Files.isRegularFile(probe)
        );

        String classpath =
                java.nio.file.Files.readString(
                        classpathFile
                ).strip();

        String javaExecutable = java.nio.file.Path.of(
                System.getProperty("java.home"),
                "bin",
                "java"
        ).toString();

        var command = new ArrayList<>(List.of(
                javaExecutable,
                "-Xms32m",
                "-Xmx192m",
                "--class-path",
                classpath,
                probe.toString(),
                backendUrl,
                identity.assignmentEventId().toString(),
                identity.executionId().toString(),
                Long.toString(identity.jobId()),
                Long.toString(identity.attemptId()),
                Integer.toString(identity.attemptNumber()),
                identity.workerId(),
                identity.workerInstanceId().toString(),
                Long.toString(identity.fencingToken()),
                Long.toString(identity.executionVersion()),
                identity.startedAt().toString(),
                leaseExpiresAt.toString(),
                Integer.toString(timeout)
        ));

        if (outageMode) {

            command.add("outage");
        }

        var output = java.nio.file.Files.createTempFile(
                "taskmesh-worker-probe-",
                ".log"
        );

        Process process = null;

        try {

            var builder = new ProcessBuilder(command);

            builder.directory(root.toFile());

            builder.redirectErrorStream(true);

            builder.redirectOutput(output.toFile());

            builder.environment().put(
                    "TASKMESH_PROBE_SECRET",
                    identity.workerId().equals(SECOND_WORKER)
                            ? SECOND_SECRET
                            : HTTP_SECRET
            );

            process = builder.start();

            assertTrue(
                    process.waitFor(
                            45,
                            TimeUnit.SECONDS
                    ),
                    "Production worker probe timed out"
            );

            String logs =
                    java.nio.file.Files.readString(output);

            assertEquals(
                    0,
                    process.exitValue(),
                    logs
            );

            assertEquals(
                    1,
                    receiptCount(fixture)
            );

            UUID storedReport = jdbc.queryForObject(
                    """
                    SELECT report_id
                    FROM worker_result_inbox
                    WHERE attempt_id = ?
                    """,
                    UUID.class,
                    fixture.attemptId()
            );

            assertTrue(
                    logs.contains(
                            "PROBE_OK reportId="
                                    + storedReport
                    ),
                    logs
            );

            assertEquals(
                    "SUCCEEDED",
                    jdbc.queryForObject(
                            """
                            SELECT reported_status
                            FROM worker_result_inbox
                            WHERE report_id = ?
                            """,
                            String.class,
                            storedReport
                    )
            );

            assertEquals(
                    "PENDING",
                    jdbc.queryForObject(
                            """
                            SELECT status
                            FROM worker_result_inbox
                            WHERE report_id = ?
                            """,
                            String.class,
                            storedReport
                    )
            );

            assertEquals(
                    Boolean.TRUE,
                    jdbc.queryForObject(
                            """
                            SELECT result_payload IS NOT NULL
                            FROM worker_result_inbox
                            WHERE report_id = ?
                            """,
                            Boolean.class,
                            storedReport
                    )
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

            assertEquals(
                    "RUNNING",
                    jdbc.queryForObject(
                            """
                            SELECT status
                            FROM execution_attempts
                            WHERE id = ?
                            """,
                            String.class,
                            fixture.attemptId()
                    )
            );

            assertEquals(
                    "ACTIVE",
                    jdbc.queryForObject(
                            """
                            SELECT status
                            FROM execution_leases
                            WHERE attempt_id = ?
                            """,
                            String.class,
                            fixture.attemptId()
                    )
            );

            System.out.println(
                    "PASS: Production worker JVM executed simulation"
            );

            System.out.println(
                    "PASS: Real HTTP result durably acknowledged"
            );

            System.out.println(
                    "PASS: Duplicate submission recognized"
            );

            System.out.println(
                    "PASS: Exactly one committed result receipt"
            );

            System.out.println(
                    "PASS: Authoritative execution state unchanged"
            );

        } finally {

            if (process != null && process.isAlive()) {

                process.destroyForcibly();

                process.waitFor(
                        5,
                        TimeUnit.SECONDS
                );
            }

            java.nio.file.Files.deleteIfExists(output);
        }
    }

    @AfterEach
    void removeAllCommittedFixtures() {

        assertAll(
                committedFixtures.reversed()
                        .stream()
                        .map(fixture ->
                                (org.junit.jupiter.api.function.Executable)
                                        () -> {

                                            committedFixture = fixture;

                                            removeCommittedFixture();
                                        })
        );

        committedFixtures.clear();
    }

    @Test
    void shouldIsolateWorkerReportingFailureAndRecover()
            throws Exception {

        fixtureWorkerId = HTTP_WORKER;

        var first = createCommittedFixture();

        fixtureWorkerId = SECOND_WORKER;

        var second = createCommittedFixture();

        var firstIdentity = report(first);

        var secondIdentity = report(second);

        assertEquals(
                HTTP_WORKER,
                firstIdentity.workerId()
        );

        assertEquals(
                SECOND_WORKER,
                secondIdentity.workerId()
        );

        assertNotEquals(
                firstIdentity.workerInstanceId(),
                secondIdentity.workerInstanceId()
        );

        assertNotEquals(
                firstIdentity.executionId(),
                secondIdentity.executionId()
        );

        assertNotEquals(
                firstIdentity.attemptId(),
                secondIdentity.attemptId()
        );

        // Verify credential and ownership isolation
        // before launching either worker.

        try (var client = httpClient()) {

            var unauthorized = send(
                    client,
                    firstIdentity,
                    SECOND_SECRET
            );

            assertEquals(
                    401,
                    unauthorized.statusCode()
            );

            var foreignReport = send(
                    client,
                    secondIdentity,
                    HTTP_SECRET
            );

            assertEquals(
                    403,
                    foreignReport.statusCode()
            );
        }

        assertEquals(0, receiptCount(first));

        assertEquals(0, receiptCount(second));

        // Launch both production worker JVMs in parallel.

        List<String> completed;

        try (var proxy = new FaultProxy(port)) {

            List<Callable<String>> operations =
                    List.of(
                            () -> {

                                executeWorkerProbe(
                                        first,
                                        proxy.baseUrl(),
                                        true
                                );

                                return HTTP_WORKER;
                            },

                            () -> {

                                try {

                                    assertTrue(
                                            proxy.firstCycleFailed.await(
                                                    20,
                                                    TimeUnit.SECONDS
                                            ),
                                            "Worker outage was not observed"
                                    );

                                    assertFalse(
                                            proxy.recoveryAllowed.get()
                                    );

                                    assertEquals(
                                            0,
                                            receiptCount(first)
                                    );

                                    executeWorkerProbe(
                                            second,
                                            "http://127.0.0.1:" + port,
                                            false
                                    );

                                    // The healthy worker has finished
                                    // while the affected worker's
                                    // reporting path is still unavailable.
                                    assertEquals(
                                            1,
                                            receiptCount(second)
                                    );

                                    assertEquals(
                                            0,
                                            receiptCount(first)
                                    );

                                    assertFalse(
                                            proxy.recoveryAllowed.get()
                                    );

                                    System.out.println(
                                            "PASS: Healthy worker completed during other worker outage"
                                    );

                                    return SECOND_WORKER;

                                } finally {

                                    // Permit the first worker to
                                    // recover only after the healthy
                                    // worker has been verified.
                                    proxy.recoveryAllowed.set(true);
                                }
                            }
                    );

            completed = concurrently(operations);

            assertTrue(
                    proxy.requests.get() >= 7
            );

            assertEquals(
                    proxy.requests.get(),
                    proxy.bodies.size()
            );

            for (byte[] body : proxy.bodies) {

                assertArrayEquals(
                        proxy.bodies.getFirst(),
                        body
                );
            }

            assertEquals(
                    List.of(
                            "DURABLY_RECEIVED",
                            "DURABLE_DUPLICATE",
                            "DURABLE_DUPLICATE"
                    ),
                    proxy.upstreamDispositions
            );

            assertTrue(
                    proxy.lostAcknowledgement.get()
            );

            System.out.println(
                    "PASS: Affected worker recovered independently"
            );

            System.out.println(
                    "PASS: Original report bytes preserved across retries"
            );

            System.out.println(
                    "PASS: Post-commit acknowledgement failure recovered"
            );
        }

        assertEquals(
                List.of(HTTP_WORKER, SECOND_WORKER),
                completed
        );

        assertEquals(1, receiptCount(first));

        assertEquals(1, receiptCount(second));

        UUID firstReport = jdbc.queryForObject(
                """
                SELECT report_id
                FROM worker_result_inbox
                WHERE attempt_id = ?
                """,
                UUID.class,
                first.attemptId()
        );

        UUID secondReport = jdbc.queryForObject(
                """
                SELECT report_id
                FROM worker_result_inbox
                WHERE attempt_id = ?
                """,
                UUID.class,
                second.attemptId()
        );

        assertNotEquals(
                firstReport,
                secondReport
        );

        assertEquals(
                firstIdentity.workerInstanceId(),
                jdbc.queryForObject(
                        """
                        SELECT worker_instance_id
                        FROM worker_result_inbox
                        WHERE report_id = ?
                        """,
                        UUID.class,
                        firstReport
                )
        );

        assertEquals(
                secondIdentity.workerInstanceId(),
                jdbc.queryForObject(
                        """
                        SELECT worker_instance_id
                        FROM worker_result_inbox
                        WHERE report_id = ?
                        """,
                        UUID.class,
                        secondReport
                )
        );

        assertEquals(
                2L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM worker_result_inbox
                        WHERE attempt_id IN (?, ?)
                          AND status = 'PENDING'
                          AND reported_status = 'SUCCEEDED'
                        """,
                        Long.class,
                        first.attemptId(),
                        second.attemptId()
                )
        );

        assertEquals(
                2L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(DISTINCT worker_registry_id)
                        FROM worker_result_inbox
                        WHERE attempt_id IN (?, ?)
                        """,
                        Long.class,
                        first.attemptId(),
                        second.attemptId()
                )
        );

        System.out.println(
                "PASS: Independent worker credentials verified"
        );

        System.out.println(
                "PASS: Foreign worker report rejected"
        );

        System.out.println(
                "PASS: Two production worker JVMs completed"
        );

        System.out.println(
                "PASS: Two independent durable result receipts"
        );

        System.out.println(
                "PASS: Duplicate reports did not create additional rows"
        );

        System.out.println(
                "PASS: Worker ownership identities preserved"
        );
    }


    private static final class FaultProxy
            implements AutoCloseable {

        private final java.util.concurrent.atomic.AtomicInteger
                requests =
                        new java.util.concurrent.atomic.AtomicInteger();

        private final CountDownLatch firstCycleFailed =
                new CountDownLatch(1);

        private final java.util.concurrent.atomic.AtomicBoolean
                recoveryAllowed =
                        new java.util.concurrent.atomic.AtomicBoolean();

        private final java.util.concurrent.atomic.AtomicBoolean
                lostAcknowledgement =
                        new java.util.concurrent.atomic.AtomicBoolean();

        private final List<byte[]> bodies =
                new java.util.concurrent.CopyOnWriteArrayList<>();

        private final List<String> upstreamDispositions =
                new java.util.concurrent.CopyOnWriteArrayList<>();

        private final com.sun.net.httpserver.HttpServer server;

        private final java.util.concurrent.ExecutorService executor;

        private final HttpClient upstream;

        private final URI upstreamUri;

        private final tools.jackson.databind.json.JsonMapper mapper =
                tools.jackson.databind.json.JsonMapper
                        .builder()
                        .build();

        private FaultProxy(int backendPort)
                throws java.io.IOException {

            upstreamUri = URI.create(
                    "http://127.0.0.1:"
                            + backendPort
                            + "/api/internal/workers/results/receipt"
            );

            upstream = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(2))
                    .followRedirects(
                            HttpClient.Redirect.NEVER
                    )
                    .version(HttpClient.Version.HTTP_1_1)
                    .build();

            server = com.sun.net.httpserver.HttpServer.create(
                    new java.net.InetSocketAddress(
                            "127.0.0.1",
                            0
                    ),
                    0
            );

            executor =
                    Executors.newVirtualThreadPerTaskExecutor();

            server.setExecutor(executor);

            server.createContext(
                    "/api/internal/workers/results/receipt",
                    this::handle
            );

            server.start();
        }

        private String baseUrl() {

            return "http://127.0.0.1:"
                    + server.getAddress().getPort();
        }

        private void handle(
                com.sun.net.httpserver.HttpExchange exchange
        ) throws java.io.IOException {

            try {

                byte[] body = exchange.getRequestBody()
                        .readNBytes(
                                WorkerExecutionResultCodec
                                        .MAX_REPORT_BYTES + 1
                        );

                bodies.add(body);

                int attempt = requests.incrementAndGet();

                // Complete first reporting cycle fails
                // without contacting the backend.
                if (attempt <= 4
                        || !recoveryAllowed.get()) {

                    if (attempt == 4) {

                        firstCycleFailed.countDown();
                    }

                    respond(
                            exchange,
                            503,
                            new byte[0]
                    );

                    return;
                }

                var request = HttpRequest.newBuilder(
                                upstreamUri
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
                                exchange.getRequestHeaders()
                                        .getFirst(
                                                "X-TaskMesh-Worker-Id"
                                        )
                        )
                        .header(
                                "X-TaskMesh-Worker-Secret",
                                exchange.getRequestHeaders()
                                        .getFirst(
                                                "X-TaskMesh-Worker-Secret"
                                        )
                        )
                        .POST(
                                HttpRequest.BodyPublishers
                                        .ofByteArray(body)
                        )
                        .build();

                var response = upstream.send(
                        request,
                        HttpResponse.BodyHandlers.ofByteArray()
                );

                if (response.statusCode() == 200) {

                    Map<?, ?> acknowledgement =
                            mapper.readValue(
                                    response.body(),
                                    Map.class
                            );

                    upstreamDispositions.add(
                            acknowledgement.get(
                                    "disposition"
                            ).toString()
                    );
                }

                if (response.statusCode() == 200
                        && lostAcknowledgement.compareAndSet(
                                false,
                                true
                        )) {

                    // Backend has committed the report,
                    // but the worker receives a failure.
                    respond(
                            exchange,
                            503,
                            new byte[0]
                    );

                    return;
                }

                respond(
                        exchange,
                        response.statusCode(),
                        response.body()
                );

            } catch (InterruptedException exception) {

                Thread.currentThread().interrupt();

                throw new java.io.IOException(
                        "Fault proxy interrupted"
                );

            } finally {

                exchange.close();
            }
        }

        private static void respond(
                com.sun.net.httpserver.HttpExchange exchange,
                int status,
                byte[] body
        ) throws java.io.IOException {

            exchange.getResponseHeaders().set(
                    "Content-Type",
                    "application/json"
            );

            if (body.length == 0) {

                exchange.sendResponseHeaders(
                        status,
                        -1
                );

                return;
            }

            exchange.sendResponseHeaders(
                    status,
                    body.length
            );

            exchange.getResponseBody().write(body);
        }

        @Override
        public void close() {

            server.stop(0);

            executor.shutdownNow();

            upstream.close();
        }
    }


}
