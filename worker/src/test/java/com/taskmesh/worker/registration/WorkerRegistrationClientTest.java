package com.taskmesh.worker.registration;

import com.sun.net.httpserver.HttpServer;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.WorkerStatus;

import com.taskmesh.worker.registration
        .WorkerRegistrationClient.RegistrationRequest;

import com.taskmesh.worker.registration
        .WorkerRegistrationClient.RegistrationException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class WorkerRegistrationClientTest {

    private static final String WORKER_ID =
            "worker-test-a";

    private static final String SECRET =
            "a".repeat(64);

    private final UUID instanceId =
            UUID.randomUUID();

    private final AtomicInteger calls =
            new AtomicInteger();

    private final List<Long> delays =
            new ArrayList<>();

    private final List<CapturedRequest> captured =
            new CopyOnWriteArrayList<>();

    private HttpServer server;

    private URI baseUri;

    private WorkerRegistrationClient client;

    private record CapturedRequest(
            String method,
            String workerId,
            String secret,
            String body,
            String previousInstanceId
    ) {}

    @FunctionalInterface
    private interface Reply {

        int status(int attempt);
    }

    @BeforeEach
    void initialize() throws IOException {

        server = HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0),
                0
        );

        server.start();

        baseUri = URI.create(
                "http://127.0.0.1:"
                        + server.getAddress().getPort()
        );

        client = new WorkerRegistrationClient(
                baseUri,
                delays::add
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

    private RegistrationRequest request() {

        return new RegistrationRequest(
                WORKER_ID,
                instanceId,
                "Test Worker",
                "localhost",
                "0.0.1",
                2,
                10,
                List.of(
                        JobType.SIMULATION,
                        JobType.CHECKSUM
                )
        );
    }

    private String successfulResponse() {

        return """
                {
                  "id": 1,
                  "workerId": "%s",
                  "instanceId": "%s",
                  "workerName": "Test Worker",
                  "status": "REGISTERING",
                  "maxConcurrentJobs": 2,
                  "activeJobs": 0,
                  "heartbeatIntervalSeconds": 10,
                  "supportedJobTypes": [
                    "CHECKSUM",
                    "SIMULATION"
                  ],
                  "registeredAt": "2026-12-23T00:00:00Z"
                }
                """.formatted(
                WORKER_ID,
                instanceId
        );
    }

    private void installHandler(
            Reply reply,
            String successBody
    ) {

        installHandler("register", reply, successBody);
    }

    private void installHandler(
            String action,
            Reply reply,
            String successBody
    ) {

        server.createContext(
                "/api/internal/workers/" + action,
                exchange -> {

                    try {

                        int attempt =
                                calls.incrementAndGet();

                        captured.add(
                                new CapturedRequest(
                                        exchange.getRequestMethod(),
                                        exchange.getRequestHeaders()
                                                .getFirst(
                                                        "X-TaskMesh-Worker-Id"
                                                ),
                                        exchange.getRequestHeaders()
                                                .getFirst(
                                                        "X-TaskMesh-Worker-Secret"
                                                ),
                                        new String(
                                                exchange.getRequestBody()
                                                        .readAllBytes(),
                                                StandardCharsets.UTF_8
                                        ),
                                        exchange.getRequestHeaders()
                                                .getFirst(
                                                        "X-TaskMesh-Previous-Instance-Id"
                                                )
                                )
                        );

                        int status = reply.status(attempt);

                        String body = status == 200
                                ? successBody
                                : "Controlled HTTP failure";

                        if (status == 302) {

                            exchange.getResponseHeaders()
                                    .set(
                                            "Location",
                                            "/unexpected-redirect"
                                    );
                        }

                        byte[] bytes = body.getBytes(
                                StandardCharsets.UTF_8
                        );

                        exchange.getResponseHeaders()
                                .set(
                                        "Content-Type",
                                        "application/json"
                                );

                        exchange.sendResponseHeaders(
                                status,
                                bytes.length
                        );

                        exchange.getResponseBody()
                                .write(bytes);

                    } finally {

                        exchange.close();
                    }
                }
        );
    }

    @Test
    void shouldSendAuthenticatedRegistrationRequest() {

        installHandler(
                attempt -> 200,
                successfulResponse()
        );

        var response = client.register(
                request(),
                SECRET
        );

        assertEquals(WORKER_ID, response.workerId());
        assertEquals(instanceId, response.instanceId());
        assertEquals(
                WorkerStatus.REGISTERING,
                response.status()
        );

        assertEquals(1, calls.get());
        assertTrue(delays.isEmpty());

        var sent = captured.getFirst();

        assertEquals("POST", sent.method());
        assertEquals(WORKER_ID, sent.workerId());
        assertTrue(SECRET.equals(sent.secret()));

        var json = JsonMapper.builder()
                .build()
                .readTree(sent.body());

        assertEquals(
                instanceId.toString(),
                json.get("instanceId").asText()
        );

        assertEquals(
                2,
                json.get("maxConcurrentJobs").asInt()
        );

        assertFalse(json.has("secret"));
    }

    @Test
    void shouldRetryTemporaryFailuresWithSameRequest() {

        installHandler(
                attempt -> attempt <= 3
                        ? 503
                        : 200,
                successfulResponse()
        );

        var response = client.register(
                request(),
                SECRET
        );

        assertEquals(instanceId, response.instanceId());
        assertEquals(4, calls.get());

        assertEquals(
                List.of(250L, 500L, 1000L),
                delays
        );

        assertEquals(
                1L,
                captured.stream()
                        .map(CapturedRequest::body)
                        .distinct()
                        .count()
        );
    }

    @Test
    void shouldNotRetryPermanentHttpFailures() {

        installHandler(
                attempt -> switch (attempt) {
                    case 1 -> 400;
                    case 2 -> 401;
                    case 3 -> 403;
                    default -> 409;
                },
                successfulResponse()
        );

        for (int status : List.of(
                400, 401, 403, 409
        )) {

            var error = assertThrows(
                    RegistrationException.class,
                    () -> client.register(
                            request(),
                            SECRET
                    )
            );

            assertTrue(
                    error.getMessage().contains(
                            "HTTP " + status
                    )
            );
        }

        assertEquals(4, calls.get());
        assertTrue(delays.isEmpty());
    }

    @Test
    void shouldStopAfterFourFailedAttempts() {

        installHandler(
                attempt -> 503,
                successfulResponse()
        );

        var error = assertThrows(
                RegistrationException.class,
                () -> client.register(
                        request(),
                        SECRET
                )
        );

        assertTrue(
                error.getMessage().contains(
                        "after 4 attempts"
                )
        );

        assertEquals(4, calls.get());

        assertEquals(
                List.of(250L, 500L, 1000L),
                delays
        );
    }

    @Test
    void shouldRejectMalformedSuccessfulResponse() {

        installHandler(
                attempt -> 200,
                "invalid-json"
        );

        assertThrows(
                RegistrationException.class,
                () -> client.register(
                        request(),
                        SECRET
                )
        );

        assertEquals(1, calls.get());
        assertTrue(delays.isEmpty());
    }

    @Test
    void shouldRejectMismatchedProcessInstance() {

        installHandler(
                attempt -> 200,
                successfulResponse().replace(
                        instanceId.toString(),
                        UUID.randomUUID().toString()
                )
        );

        assertThrows(
                RegistrationException.class,
                () -> client.register(
                        request(),
                        SECRET
                )
        );

        assertEquals(1, calls.get());
        assertTrue(delays.isEmpty());
    }

    @Test
    void shouldNeverFollowHttpRedirects() {

        AtomicInteger redirected =
                new AtomicInteger();

        server.createContext(
                "/unexpected-redirect",
                exchange -> {

                    redirected.incrementAndGet();

                    exchange.sendResponseHeaders(
                            200,
                            -1
                    );

                    exchange.close();
                }
        );

        installHandler(
                attempt -> 302,
                successfulResponse()
        );

        assertThrows(
                RegistrationException.class,
                () -> client.register(
                        request(),
                        SECRET
                )
        );

        assertEquals(0, redirected.get());
        assertEquals(1, calls.get());
        assertTrue(delays.isEmpty());
    }

    @Test
    void shouldPreserveRetryInterruption() {

        installHandler(
                attempt -> 503,
                successfulResponse()
        );

        try (
                var interruptedClient =
                        new WorkerRegistrationClient(
                                baseUri,
                                milliseconds -> {
                                    throw new InterruptedException();
                                }
                        )
        ) {

            try {

                assertThrows(
                        RegistrationException.class,
                        () -> interruptedClient.register(
                                request(),
                                SECRET
                        )
                );

                assertTrue(
                        Thread.currentThread()
                                .isInterrupted()
                );

                assertEquals(1, calls.get());

            } finally {

                Thread.interrupted();
            }
        }
    }

    @Test
    void shouldRejectInsecureUriAndInvalidCredentials() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerRegistrationClient(
                        URI.create(
                                "http://example.com:8093"
                        )
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> client.register(
                        request(),
                        "invalid-secret"
                )
        );

        assertEquals(0, calls.get());
    }

    @Test
    void shouldSendReadyAndOfflineNotifications() {

        installHandler(
                "ready",
                attempt -> 200,
                successfulResponse().replace(
                        "REGISTERING",
                        "ONLINE"
                )
        );

        installHandler(
                "offline",
                attempt -> 200,
                successfulResponse().replace(
                        "REGISTERING",
                        "OFFLINE"
                )
        );

        assertEquals(
                WorkerStatus.ONLINE,
                client.ready(request(), SECRET).status()
        );

        assertEquals(
                WorkerStatus.OFFLINE,
                client.offline(request(), SECRET).status()
        );

        assertEquals(2, calls.get());
        assertTrue(delays.isEmpty());

        var mapper = JsonMapper.builder().build();

        for (var sent : captured) {

            assertEquals(WORKER_ID, sent.workerId());

            var json = mapper.readTree(sent.body());

            assertEquals(
                    instanceId.toString(),
                    json.get("instanceId").asText()
            );

            assertEquals(1, json.size());
            assertNull(sent.previousInstanceId());
        }
    }

    @Test
    void shouldPreservePreviousInstanceDuringReplacementRetries() {

        UUID previous = UUID.randomUUID();

        installHandler(
                "replace",
                attempt -> attempt == 1 ? 503 : 200,
                successfulResponse()
        );

        var response = client.replace(
                request(),
                SECRET,
                previous
        );

        assertEquals(instanceId, response.instanceId());
        assertEquals(2, calls.get());
        assertEquals(List.of(250L), delays);

        assertEquals(
                captured.getFirst().body(),
                captured.getLast().body()
        );

        for (var sent : captured) {

            assertEquals(
                    previous.toString(),
                    sent.previousInstanceId()
            );
        }
    }

    @Test
    void shouldRejectIncorrectLifecycleResponseState() {

        installHandler(
                "ready",
                attempt -> 200,
                successfulResponse()
        );

        assertThrows(
                RegistrationException.class,
                () -> client.ready(request(), SECRET)
        );

        assertEquals(1, calls.get());
        assertTrue(delays.isEmpty());
    }
}
