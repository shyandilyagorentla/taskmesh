package com.taskmesh.worker.execution;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.execution.WorkerExecutionGrant;

import tools.jackson.databind.json.JsonMapper;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import java.net.InetSocketAddress;
import java.net.URI;

import java.nio.charset.StandardCharsets;

import java.time.Duration;
import java.time.Instant;

import java.util.Map;
import java.util.UUID;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class WorkerExecutionClaimClientTest {

    private static final String WORKER =
            "claim-test-worker";

    private static final String SECRET =
            "a".repeat(64);

    private static final String PATH =
            "/api/internal/workers/assignments/claim-next";

    private final UUID instanceId =
            UUID.randomUUID();

    private final AtomicInteger requests =
            new AtomicInteger();

    private final AtomicReference<HttpHandler> handler =
            new AtomicReference<>();

    private final JsonMapper mapper =
            JsonMapper.builder().build();

    private HttpServer server;

    private URI backendUri;

    private WorkerExecutionClaimClient client;

    @BeforeEach
    void prepare() throws IOException {

        server = HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0),
                0
        );

        server.createContext(
                PATH,
                exchange -> {

                    requests.incrementAndGet();

                    try {

                        handler.get().handle(exchange);

                    } finally {

                        exchange.close();
                    }
                }
        );

        server.start();

        backendUri = URI.create(
                "http://127.0.0.1:"
                        + server.getAddress().getPort()
        );

        client = new WorkerExecutionClaimClient(
                backendUri,
                WORKER,
                instanceId,
                SECRET
        );
    }

    @AfterEach
    void cleanup() {

        if (client != null) {

            client.close();
        }

        if (server != null) {

            server.stop(0);
        }
    }

    private WorkerExecutionGrant grant(
            String workerId,
            UUID workerInstanceId
    ) {

        Instant started = Instant.now()
                .minusSeconds(1);

        return new WorkerExecutionGrant(

                UUID.randomUUID(),

                UUID.randomUUID(),

                10L,

                20L,

                1,

                workerId,

                workerInstanceId,

                1L,

                1L,

                JobType.SIMULATION,

                JobPriority.NORMAL,

                Map.of("durationMs", 500),

                30,

                started,

                started.plusSeconds(60)
        );
    }

    private void respond(
            HttpExchange exchange,
            int status,
            String contentType,
            byte[] body
    ) throws IOException {

        if (contentType != null) {

            exchange.getResponseHeaders().set(
                    "Content-Type",
                    contentType
            );
        }

        if (status == 204) {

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

    @Test
    void shouldRetrieveAuthenticatedExecutionGrant() {

        var expected = grant(WORKER, instanceId);

        var method = new AtomicReference<String>();

        var worker = new AtomicReference<String>();

        var credential = new AtomicReference<String>();

        var requestBody = new AtomicReference<String>();

        handler.set(exchange -> {

            method.set(exchange.getRequestMethod());

            worker.set(
                    exchange.getRequestHeaders()
                            .getFirst(
                                    "X-TaskMesh-Worker-Id"
                            )
            );

            credential.set(
                    exchange.getRequestHeaders()
                            .getFirst(
                                    "X-TaskMesh-Worker-Secret"
                            )
            );

            requestBody.set(
                    new String(
                            exchange.getRequestBody()
                                    .readAllBytes(),
                            StandardCharsets.UTF_8
                    )
            );

            respond(
                    exchange,
                    200,
                    "application/json",
                    mapper.writeValueAsBytes(expected)
            );
        });

        var actual = client.claimNext()
                .orElseThrow();

        assertEquals(expected, actual);

        assertEquals("POST", method.get());

        assertEquals(WORKER, worker.get());

        assertEquals(SECRET, credential.get());

        assertEquals(
                Map.of(
                        "workerInstanceId",
                        instanceId.toString()
                ),

                mapper.readValue(
                        requestBody.get(),
                        Map.class
                )
        );

        assertEquals(1, requests.get());
    }

    @Test
    void shouldReturnEmptyForNoAvailableAssignment() {

        handler.set(exchange ->
                respond(
                        exchange,
                        204,
                        null,
                        new byte[0]
                )
        );

        assertTrue(client.claimNext().isEmpty());

        assertEquals(1, requests.get());
    }

    @Test
    void shouldRejectInvalidWorkerCredentials() {

        handler.set(exchange ->
                respond(
                        exchange,
                        401,
                        null,
                        new byte[0]
                )
        );

        var exception = assertThrows(
                WorkerExecutionClaimClient.ClaimException.class,
                client::claimNext
        );

        assertEquals(
                WorkerExecutionClaimClient
                        .FailureReason.HTTP_REJECTED,
                exception.reason()
        );

        assertEquals(401, exception.httpStatus());

        assertEquals(1, requests.get());
    }

    @Test
    void shouldNotRetryTemporaryBackendFailure() {

        handler.set(exchange ->
                respond(
                        exchange,
                        503,
                        null,
                        new byte[0]
                )
        );

        var exception = assertThrows(
                WorkerExecutionClaimClient.ClaimException.class,
                client::claimNext
        );

        assertEquals(503, exception.httpStatus());

        assertEquals(1, requests.get());
    }

    @Test
    void shouldRejectGrantForAnotherWorker() {

        var unexpected = grant(
                "different-worker",
                instanceId
        );

        handler.set(exchange ->
                respond(
                        exchange,
                        200,
                        "application/json",
                        mapper.writeValueAsBytes(
                                unexpected
                        )
                )
        );

        var exception = assertThrows(
                WorkerExecutionClaimClient.ClaimException.class,
                client::claimNext
        );

        assertEquals(
                WorkerExecutionClaimClient
                        .FailureReason.INVALID_GRANT,
                exception.reason()
        );

        assertEquals(1, requests.get());
    }

    @Test
    void shouldRejectGrantForRetiredIncarnation() {

        var unexpected = grant(
                WORKER,
                UUID.randomUUID()
        );

        handler.set(exchange ->
                respond(
                        exchange,
                        200,
                        "application/json",
                        mapper.writeValueAsBytes(
                                unexpected
                        )
                )
        );

        var exception = assertThrows(
                WorkerExecutionClaimClient.ClaimException.class,
                client::claimNext
        );

        assertEquals(
                WorkerExecutionClaimClient
                        .FailureReason.INVALID_GRANT,
                exception.reason()
        );
    }

    @Test
    void shouldRejectMalformedGrantResponse() {

        handler.set(exchange ->
                respond(
                        exchange,
                        200,
                        "application/json",
                        "{invalid".getBytes(
                                StandardCharsets.UTF_8
                        )
                )
        );

        var exception = assertThrows(
                WorkerExecutionClaimClient.ClaimException.class,
                client::claimNext
        );

        assertEquals(
                WorkerExecutionClaimClient
                        .FailureReason.INVALID_GRANT,
                exception.reason()
        );
    }

    @Test
    void shouldRejectUnexpectedContentType() {

        handler.set(exchange ->
                respond(
                        exchange,
                        200,
                        "text/plain",
                        mapper.writeValueAsBytes(
                                grant(WORKER, instanceId)
                        )
                )
        );

        var exception = assertThrows(
                WorkerExecutionClaimClient.ClaimException.class,
                client::claimNext
        );

        assertEquals(
                WorkerExecutionClaimClient
                        .FailureReason.INVALID_GRANT,
                exception.reason()
        );
    }

    @Test
    void shouldRejectOversizedGrantResponse() {

        handler.set(exchange -> {

            try {

                respond(
                        exchange,
                        200,
                        "application/json",
                        new byte[2 * 1024 * 1024 + 1]
                );

            } catch (IOException ignored) {

                // Client may cancel the oversized body.
            }
        });

        var exception = assertThrows(
                WorkerExecutionClaimClient.ClaimException.class,
                client::claimNext
        );

        assertEquals(
                WorkerExecutionClaimClient
                        .FailureReason.INVALID_GRANT,
                exception.reason()
        );

        assertEquals(1, requests.get());
    }

    @Test
    void shouldRejectRedirectWithoutForwardingCredentials() {

        handler.set(exchange -> {

            exchange.getResponseHeaders().set(
                    "Location",
                    backendUri.resolve(PATH).toString()
            );

            respond(
                    exchange,
                    307,
                    null,
                    new byte[0]
            );
        });

        var exception = assertThrows(
                WorkerExecutionClaimClient.ClaimException.class,
                client::claimNext
        );

        assertEquals(307, exception.httpStatus());

        assertEquals(1, requests.get());
    }

    @Test
    void shouldRequireHttpsForRemoteBackend() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerExecutionClaimClient(
                        URI.create("http://example.com"),
                        WORKER,
                        instanceId,
                        SECRET
                )
        );
    }

    @Test
    void shouldRejectClaimsAfterClientClosure() {

        client.close();

        var exception = assertThrows(
                WorkerExecutionClaimClient.ClaimException.class,
                client::claimNext
        );

        assertEquals(
                WorkerExecutionClaimClient
                        .FailureReason.CLOSED,
                exception.reason()
        );

        assertEquals(0, requests.get());
    }

    @Test
    void shouldPreserveThreadInterruption() {

        Thread.currentThread().interrupt();

        try {

            var exception = assertThrows(
                    WorkerExecutionClaimClient.ClaimException.class,
                    client::claimNext
            );

            assertEquals(
                    WorkerExecutionClaimClient
                            .FailureReason.INTERRUPTED,
                    exception.reason()
            );

            assertTrue(
                    Thread.currentThread().isInterrupted()
            );

            assertEquals(0, requests.get());

        } finally {

            Thread.interrupted();
        }
    }

    @Test
    void shouldNotRetryAfterResponseTimeout() {

        client.close();

        client = new WorkerExecutionClaimClient(
                backendUri,
                WORKER,
                instanceId,
                SECRET,
                Duration.ofMillis(500)
        );

        handler.set(exchange -> {

            try {

                Thread.sleep(1500);

            } catch (InterruptedException exception) {

                Thread.currentThread().interrupt();
            }
        });

        var exception = assertThrows(
                WorkerExecutionClaimClient.ClaimException.class,
                client::claimNext
        );

        assertEquals(
                WorkerExecutionClaimClient
                        .FailureReason.TRANSPORT_FAILURE,
                exception.reason()
        );

        assertTrue(requests.get() <= 1);
    }

    @Test
    void shouldHandleControlledTransportFailuresWithoutRetry() {

        for (var scenario :
                WorkerTransportTestSupport.Scenario.values()) {

            var support =
                    new WorkerTransportTestSupport(scenario);

            try (var controlled = support.createClient(
                    () -> new WorkerExecutionClaimClient(
                            backendUri,
                            WORKER,
                            instanceId,
                            SECRET
                    )
            )) {

                var failure = assertThrows(
                        WorkerExecutionClaimClient
                                .ClaimException.class,
                        controlled::claimNext,
                        scenario.name()
                );

                var expected =
                        scenario.interrupted()

                        ? WorkerExecutionClaimClient
                                .FailureReason.INTERRUPTED

                        : scenario.oversized()

                        ? WorkerExecutionClaimClient
                                .FailureReason.INVALID_GRANT

                        : WorkerExecutionClaimClient
                                .FailureReason.TRANSPORT_FAILURE;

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

                support.verifyRequests(1);

            } finally {

                Thread.interrupted();
            }
        }

        assertEquals(0, requests.get());
    }
}
