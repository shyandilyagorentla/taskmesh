package com.taskmesh.worker.execution;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import com.taskmesh.common.execution.HandlerExecutionOutcome;
import com.taskmesh.common.execution.JobHandlerResult;
import com.taskmesh.common.execution.WorkerExecutionResult;
import com.taskmesh.common.execution.WorkerExecutionResultCodec;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import java.net.InetSocketAddress;
import java.net.URI;

import java.nio.charset.StandardCharsets;

import java.time.Duration;
import java.time.Instant;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

import static com.taskmesh.worker.execution
        .WorkerResultReportingClient.Disposition.*;

import static com.taskmesh.worker.execution
        .WorkerResultReportingClient.FailureReason.*;

import com.taskmesh.worker.execution
        .WorkerResultReportingClient.ReportingException;

class WorkerResultReportingClientTest {

    private static final String WORKER = "worker-1";

    private static final String SECRET = "a".repeat(64);

    private static final String PATH =
            "/api/internal/workers/results/receipt";

    private final UUID instanceId =
            UUID.randomUUID();

    private final AtomicInteger requests =
            new AtomicInteger();

    private final List<byte[]> bodies =
            new CopyOnWriteArrayList<>();

    private final List<String> workerHeaders =
            new CopyOnWriteArrayList<>();

    private final List<String> secretHeaders =
            new CopyOnWriteArrayList<>();

    private HttpServer server;

    private ExecutorService executor;

    private URI baseUri;

    @FunctionalInterface
    private interface ResponsePlan {

        void respond(
                HttpExchange exchange,
                int attempt
        ) throws IOException;
    }

    @BeforeEach
    void startServer() throws IOException {

        server = HttpServer.create(
                new InetSocketAddress(
                        "127.0.0.1",
                        0
                ),
                0
        );

        executor =
                Executors.newVirtualThreadPerTaskExecutor();

        server.setExecutor(executor);

        server.start();

        baseUri = URI.create(
                "http://127.0.0.1:"
                        + server.getAddress().getPort()
        );
    }

    @AfterEach
    void stopServer() {

        if (server != null) {

            server.stop(0);
        }

        if (executor != null) {

            executor.shutdownNow();
        }
    }

    private WorkerResultReportingClient client() {

        return new WorkerResultReportingClient(
                baseUri,
                WORKER,
                instanceId,
                SECRET,
                Duration.ofSeconds(3),
                List.of(
                        Duration.ZERO,
                        Duration.ZERO,
                        Duration.ZERO
                )
        );
    }

    private WorkerExecutionResult report() {

        return report(WORKER, instanceId);
    }

    private WorkerExecutionResult report(
            String worker,
            UUID instance
    ) {

        Instant started =
                Instant.parse(
                        "2026-12-23T00:00:00Z"
                );

        return new WorkerExecutionResult(
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                15L,
                21L,
                1,
                worker,
                instance,
                100L,
                4L,
                started,
                started.plusSeconds(5),
                HandlerExecutionOutcome.success(
                        JobHandlerResult.success(
                                Map.of("completed", true)
                        )
                )
        );
    }

    private void serve(ResponsePlan plan) {

        server.createContext(PATH, exchange -> {

            try {

                int attempt = requests.incrementAndGet();

                bodies.add(
                        exchange.getRequestBody()
                                .readAllBytes()
                );

                workerHeaders.add(
                        exchange.getRequestHeaders()
                                .getFirst(
                                        "X-TaskMesh-Worker-Id"
                                )
                );

                secretHeaders.add(
                        exchange.getRequestHeaders()
                                .getFirst(
                                        "X-TaskMesh-Worker-Secret"
                                )
                );

                plan.respond(exchange, attempt);

            } finally {

                exchange.close();
            }
        });
    }

    private static void respond(
            HttpExchange exchange,
            int status,
            String body
    ) throws IOException {

        byte[] bytes =
                body.getBytes(StandardCharsets.UTF_8);

        exchange.getResponseHeaders().set(
                "Content-Type",
                "application/json"
        );

        exchange.sendResponseHeaders(
                status,
                bytes.length
        );

        exchange.getResponseBody().write(bytes);
    }

    private String acknowledgement(
            WorkerExecutionResult report,
            String disposition
    ) {

        return """
                {
                    "reportId": "%s",
                    "workerId": "%s",
                    "workerInstanceId": "%s",
                    "disposition": "%s"
                }
                """.formatted(
                report.reportId(),
                report.workerId(),
                report.workerInstanceId(),
                disposition
        );
    }

    @Test
    void shouldReportResultAndAcceptDuplicateAcknowledgement()
            throws Exception {

        var report = report();

        serve((exchange, attempt) -> respond(
                exchange,
                200,
                acknowledgement(
                        report,
                        attempt == 1
                                ? "DURABLY_RECEIVED"
                                : "DURABLE_DUPLICATE"
                )
        ));

        try (var client = client()) {

            assertEquals(
                    DURABLY_RECEIVED,
                    client.report(report)
            );

            assertEquals(
                    DURABLE_DUPLICATE,
                    client.report(report)
            );
        }

        assertEquals(2, requests.get());

        assertArrayEquals(
                bodies.get(0),
                bodies.get(1)
        );

        assertEquals(
                List.of(WORKER, WORKER),
                workerHeaders
        );

        assertEquals(
                List.of(SECRET, SECRET),
                secretHeaders
        );

        var decoded =
                new WorkerExecutionResultCodec()
                        .decode(bodies.getFirst());

        assertEquals(report, decoded);
    }

    @Test
    void shouldRetryTemporaryHttpFailuresWithIdenticalBody() {

        var report = report();

        serve((exchange, attempt) -> {

            int status = switch (attempt) {

                case 1 -> 503;
                case 2 -> 429;
                case 3 -> 502;
                default -> 200;
            };

            respond(
                    exchange,
                    status,
                    status == 200
                            ? acknowledgement(
                                    report,
                                    "DURABLE_DUPLICATE"
                            )
                            : "{}"
            );
        });

        try (var client = client()) {

            assertEquals(
                    DURABLE_DUPLICATE,
                    client.report(report)
            );
        }

        assertEquals(4, requests.get());

        for (byte[] body : bodies) {

            assertArrayEquals(
                    bodies.getFirst(),
                    body
            );
        }
    }

    @Test
    void shouldStopAfterMaximumRetryAttempts() {

        serve((exchange, attempt) ->
                respond(exchange, 503, "{}")
        );

        try (var client = client()) {

            var error = assertThrows(
                    ReportingException.class,
                    () -> client.report(report())
            );

            assertEquals(
                    RETRIES_EXHAUSTED,
                    error.reason()
            );

            assertEquals(503, error.httpStatus());
        }

        assertEquals(4, requests.get());
    }

    @Test
    void shouldNotRetryPermanentHttpRejection() {

        serve((exchange, attempt) ->
                respond(exchange, 409, "{}")
        );

        try (var client = client()) {

            var error = assertThrows(
                    ReportingException.class,
                    () -> client.report(report())
            );

            assertEquals(
                    HTTP_REJECTED,
                    error.reason()
            );

            assertEquals(409, error.httpStatus());
        }

        assertEquals(1, requests.get());
    }

    @Test
    void shouldRejectMismatchedAcknowledgementIdentity() {

        var report = report();

        String wrong = acknowledgement(
                report,
                "DURABLY_RECEIVED"
        ).replace(
                report.reportId().toString(),
                UUID.randomUUID().toString()
        );

        serve((exchange, attempt) ->
                respond(exchange, 200, wrong)
        );

        try (var client = client()) {

            var error = assertThrows(
                    ReportingException.class,
                    () -> client.report(report)
            );

            assertEquals(
                    INVALID_ACKNOWLEDGEMENT,
                    error.reason()
            );
        }

        assertEquals(1, requests.get());
    }

    @Test
    void shouldRejectMalformedAcknowledgements() {

        var report = report();

        serve((exchange, attempt) -> {

            String body = switch (attempt) {

                case 1 -> "not-json";

                case 2 -> acknowledgement(
                        report,
                        "UNKNOWN"
                );

                case 3 -> acknowledgement(
                        report,
                        "DURABLY_RECEIVED"
                ) + "{}";

                default -> acknowledgement(
                        report,
                        "DURABLY_RECEIVED"
                ).replace(
                        "\"workerId\":",
                        "\"workerId\":\"worker-1\",\"workerId\":"
                );
            };

            respond(exchange, 200, body);
        });

        try (var client = client()) {

            for (int i = 0; i < 4; i++) {

                var error = assertThrows(
                        ReportingException.class,
                        () -> client.report(report)
                );

                assertEquals(
                        INVALID_ACKNOWLEDGEMENT,
                        error.reason()
                );
            }
        }

        assertEquals(4, requests.get());
    }

    @Test
    void shouldRejectOversizedAcknowledgement() {

        serve((exchange, attempt) ->
                respond(
                        exchange,
                        200,
                        "a".repeat(16384)
                )
        );

        try (var client = client()) {

            var error = assertThrows(
                    ReportingException.class,
                    () -> client.report(report())
            );

            assertEquals(
                    INVALID_ACKNOWLEDGEMENT,
                    error.reason()
            );
        }

        assertEquals(1, requests.get());
    }

    @Test
    void shouldRejectForeignWorkerReportsBeforeNetworkAccess() {

        try (var client = client()) {

            var foreign = report(
                    "worker-2",
                    instanceId
            );

            var stale = report(
                    WORKER,
                    UUID.randomUUID()
            );

            for (var result : List.of(foreign, stale)) {

                var error = assertThrows(
                        ReportingException.class,
                        () -> client.report(result)
                );

                assertEquals(
                        INVALID_REPORT,
                        error.reason()
                );
            }
        }

        assertEquals(0, requests.get());
    }

    @Test
    void shouldRejectUnsafeBackendUrisAndInvalidCredentials() {

        for (String uri : List.of(
                "http://example.com",
                "https://user@example.com",
                "https://example.com/api",
                "https://example.com?secret=value",
                "https://example.com#fragment",
                "ftp://localhost"
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> new WorkerResultReportingClient(
                            URI.create(uri),
                            WORKER,
                            instanceId,
                            SECRET
                    )
            );
        }

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerResultReportingClient(
                        baseUri,
                        WORKER,
                        instanceId,
                        "invalid-secret"
                )
        );
    }

    @Test
    void shouldPreserveInterruptionAndRejectClosedClient() {

        var client = client();

        try {

            Thread.currentThread().interrupt();

            var interrupted = assertThrows(
                    ReportingException.class,
                    () -> client.report(report())
            );

            assertEquals(
                    INTERRUPTED,
                    interrupted.reason()
            );

            assertTrue(
                    Thread.currentThread().isInterrupted()
            );

        } finally {

            Thread.interrupted();

            client.close();
        }

        var closed = assertThrows(
                ReportingException.class,
                () -> client.report(report())
        );

        assertEquals(CLOSED, closed.reason());

        assertEquals(0, requests.get());
    }

    @Test
    void shouldRetryTimedOutRequestWithSameReport() {

        var report = report();

        serve((exchange, attempt) -> {

            if (attempt == 1) {

                try {

                    Thread.sleep(
                            Duration.ofSeconds(3)
                    );

                } catch (InterruptedException exception) {

                    Thread.currentThread().interrupt();

                    return;
                }
            }

            respond(
                    exchange,
                    200,
                    acknowledgement(
                            report,
                            "DURABLE_DUPLICATE"
                    )
            );
        });

        try (var client =
                     new WorkerResultReportingClient(
                             baseUri,
                             WORKER,
                             instanceId,
                             SECRET,
                             Duration.ofMillis(1500),
                             List.of(Duration.ZERO)
                     )) {

            assertEquals(
                    DURABLE_DUPLICATE,
                    client.report(report)
            );
        }

        assertEquals(2, requests.get());

        assertArrayEquals(
                bodies.get(0),
                bodies.get(1)
        );
    }

    @Test
    void shouldNotFollowRedirects() {

        var redirected = new AtomicInteger();

        server.createContext(
                "/unexpected",
                exchange -> {

                    redirected.incrementAndGet();

                    exchange.close();
                }
        );

        serve((exchange, attempt) -> {

            exchange.getResponseHeaders().set(
                    "Location",
                    baseUri.resolve(
                            "/unexpected"
                    ).toString()
            );

            respond(exchange, 307, "{}");
        });

        try (var client = client()) {

            var error = assertThrows(
                    ReportingException.class,
                    () -> client.report(report())
            );

            assertEquals(
                    HTTP_REJECTED,
                    error.reason()
            );

            assertEquals(307, error.httpStatus());
        }

        assertEquals(1, requests.get());

        assertEquals(0, redirected.get());
    }

    @Test
    void shouldHandleControlledTransportFailuresWithStableReportIdentity() {

        var originalReport = report();

        for (var scenario :
                WorkerTransportTestSupport.Scenario.values()) {

            var support =
                    new WorkerTransportTestSupport(scenario);

            try (var controlled = support.createClient(
                    () -> new WorkerResultReportingClient(
                            baseUri,
                            WORKER,
                            instanceId,
                            SECRET,
                            Duration.ofSeconds(3),
                            List.of(Duration.ZERO)
                    )
            )) {

                var failure = assertThrows(
                        ReportingException.class,
                        () -> controlled.report(originalReport),
                        scenario.name()
                );

                var expected =
                        scenario.interrupted()

                        ? INTERRUPTED

                        : scenario.oversized()

                        ? INVALID_ACKNOWLEDGEMENT

                        : RETRIES_EXHAUSTED;

                assertEquals(
                        expected,
                        failure.reason(),
                        scenario.name()
                );

                assertEquals(
                        scenario.oversized() ? 200 : 0,
                        failure.httpStatus()
                );

                assertEquals(
                        scenario.interrupted(),
                        Thread.currentThread().isInterrupted()
                );

                support.verifyRequests(
                        scenario.interrupted()
                                || scenario.oversized()
                                ? 1 : 2
                );

            } finally {

                Thread.interrupted();
            }
        }

        assertEquals(0, requests.get());
    }
}
