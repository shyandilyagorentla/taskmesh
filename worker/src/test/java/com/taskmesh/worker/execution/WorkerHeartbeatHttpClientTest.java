package com.taskmesh.worker.execution;

import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpExchange;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.junit.jupiter.api.*;

import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;

import java.nio.charset.StandardCharsets;

import java.time.Duration;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import java.util.function.IntFunction;

import static org.junit.jupiter.api.Assertions.*;

import static com.taskmesh.worker.execution
        .WorkerHeartbeatHttpClient.Disposition.*;

import static com.taskmesh.worker.execution
        .WorkerHeartbeatHttpClient.FailureReason.*;

class WorkerHeartbeatHttpClientTest {

    private static final String WORKER = "worker-1";

    private static final String SECRET = "a".repeat(64);

    private static final UUID INSTANCE_ID =
            UUID.fromString(
                    "7c92b133-6a75-4b41-8e63-74632c631760"
            );

    private static final String PATH =
            "/api/internal/workers/heartbeat";

    private record Reply(
            int status,
            String contentType,
            String body
    ) {}

    private record CapturedRequest(
            String method,
            String path,
            String workerId,
            String secret,
            String contentType,
            byte[] body
    ) {}

    private HttpServer server;

    private ExecutorService executor;

    private URI baseUrl;

    private WorkerHeartbeatHttpClient client;

    private final List<CapturedRequest> captured =
            new CopyOnWriteArrayList<>();

    private volatile IntFunction<Reply> responder;

    private final JsonMapper mapper =
            JsonMapper.builder().build();

    @BeforeEach
    void setup() throws IOException {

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

        server.createContext("/", this::handle);

        responder = attempt ->
                jsonReply(
                        200,
                        acknowledgement(
                                snapshot(42L),
                                "ACCEPTED"
                        )
                );

        server.start();

        baseUrl = URI.create(
                "http://127.0.0.1:"
                        + server.getAddress().getPort()
        );

        client = new WorkerHeartbeatHttpClient(
                baseUrl,
                WORKER,
                INSTANCE_ID,
                SECRET,
                Duration.ofSeconds(2),
                Duration.ofMillis(10)
        );
    }

    @AfterEach
    void cleanup() throws InterruptedException {

        if (client != null) {

            client.close();
        }

        if (server != null) {

            server.stop(0);
        }

        if (executor != null) {

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            5,
                            TimeUnit.SECONDS
                    )
            );
        }
    }

    private void handle(
            HttpExchange exchange
    ) throws IOException {

        try {

            var request = new CapturedRequest(
                    exchange.getRequestMethod(),
                    exchange.getRequestURI().getPath(),
                    exchange.getRequestHeaders()
                            .getFirst(
                                    "X-TaskMesh-Worker-Id"
                            ),
                    exchange.getRequestHeaders()
                            .getFirst(
                                    "X-TaskMesh-Worker-Secret"
                            ),
                    exchange.getRequestHeaders()
                            .getFirst("Content-Type"),
                    exchange.getRequestBody()
                            .readNBytes(4097)
            );

            captured.add(request);

            Reply reply = responder.apply(
                    captured.size()
            );

            exchange.getResponseHeaders().set(
                    "Content-Type",
                    reply.contentType()
            );

            if (reply.status() == 302) {

                exchange.getResponseHeaders().set(
                        "Location",
                        "/unexpected"
                );
            }

            byte[] bytes = reply.body().getBytes(
                    StandardCharsets.UTF_8
            );

            exchange.sendResponseHeaders(
                    reply.status(),
                    bytes.length
            );

            exchange.getResponseBody()
                    .write(bytes);

        } finally {

            exchange.close();
        }
    }

    private WorkerPresenceSnapshot snapshot(
            long sequence
    ) {

        return new WorkerPresenceSnapshot(
                WORKER,
                INSTANCE_ID,
                sequence,
                4,
                1,
                8,
                2,
                true
        );
    }

    private String acknowledgement(
            WorkerPresenceSnapshot snapshot,
            String disposition
    ) {

        return """
                {
                    "workerId": "%s",
                    "workerInstanceId": "%s",
                    "heartbeatSequence": %d,
                    "disposition": "%s"
                }
                """.formatted(
                        snapshot.workerId(),
                        snapshot.workerInstanceId(),
                        snapshot.heartbeatSequence(),
                        disposition
                );
    }

    private static Reply jsonReply(
            int status,
            String body
    ) {

        return new Reply(
                status,
                "application/json",
                body
        );
    }

    private WorkerHeartbeatHttpClient.HeartbeatException
    assertFailure(
            WorkerHeartbeatHttpClient.FailureReason reason
    ) {

        var exception = assertThrows(
                WorkerHeartbeatHttpClient
                        .HeartbeatException.class,

                () -> client.publish(snapshot(42L))
        );

        assertEquals(
                reason,
                exception.reason()
        );

        return exception;
    }


    @Test
    void shouldRecognizeAuthenticatedDrainNotification() {

        responder = attempt ->
                jsonReply(
                        409,
                        acknowledgement(
                                snapshot(42L),
                                "DRAIN_REQUIRED"
                        )
                );

        var failure = assertFailure(
                WorkerHeartbeatHttpClient
                        .FailureReason.DRAIN_REQUIRED
        );

        assertEquals(
                409,
                failure.httpStatus()
        );

        assertEquals(
                1,
                captured.size()
        );
    }

    @Test
    void shouldRejectMismatchedDrainNotification() {

        String valid = acknowledgement(
                snapshot(42L),
                "DRAIN_REQUIRED"
        );

        for (String invalid : List.of(

                "{}",

                valid + "{}",

                valid.replace(
                        "worker-1",
                        "worker-2"
                ),

                valid.replace(
                        INSTANCE_ID.toString(),
                        UUID.randomUUID().toString()
                ),

                valid.replace(
                        "\"heartbeatSequence\": 42",
                        "\"heartbeatSequence\": 43"
                ),

                valid.replace(
                        "\"heartbeatSequence\": 42",
                        "\"heartbeatSequence\": 42.0"
                ),

                valid.replace(
                        "\"disposition\":",
                        "\"unexpected\": true,\"disposition\":"
                ),

                valid.replace(
                        "DRAIN_REQUIRED",
                        "STALE"
                ),

                valid.replace(
                        "DRAIN_REQUIRED",
                        "CONFLICT"
                )
        )) {

            captured.clear();

            responder = attempt ->
                    jsonReply(409, invalid);

            var failure = assertFailure(
                    HTTP_REJECTED
            );

            assertEquals(
                    409,
                    failure.httpStatus()
            );

            assertEquals(
                    1,
                    captured.size()
            );
        }

        captured.clear();

        responder = attempt ->
                new Reply(
                        409,
                        "text/plain",
                        valid
                );

        assertFailure(HTTP_REJECTED);

        assertEquals(1, captured.size());
    }

    @Test
    void shouldNotAcceptDrainNotificationAsSuccessfulHeartbeat() {

        responder = attempt ->
                jsonReply(
                        200,
                        acknowledgement(
                                snapshot(42L),
                                "DRAIN_REQUIRED"
                        )
                );

        var failure = assertFailure(
                INVALID_ACKNOWLEDGEMENT
        );

        assertEquals(
                200,
                failure.httpStatus()
        );

        assertEquals(
                1,
                captured.size()
        );
    }

    @Test
    void shouldPublishAuthenticatedVersionedHeartbeat() {

        assertEquals(
                ACCEPTED,
                client.publish(snapshot(42L))
        );

        assertEquals(1, captured.size());

        var request = captured.getFirst();

        assertEquals("POST", request.method());

        assertEquals(PATH, request.path());

        assertEquals(WORKER, request.workerId());

        assertEquals(SECRET, request.secret());

        assertEquals(
                "application/json",
                request.contentType()
        );

        Map<?, ?> fields = mapper.readValue(
                request.body(),
                Map.class
        );

        assertEquals(9, fields.size());

        assertEquals(1, fields.get("heartbeatVersion"));

        assertEquals(WORKER, fields.get("workerId"));

        assertEquals(
                INSTANCE_ID.toString(),
                fields.get("workerInstanceId")
        );

        assertEquals(42, fields.get("heartbeatSequence"));

        assertEquals(4, fields.get("maxConcurrentJobs"));

        assertEquals(1, fields.get("occupiedExecutionSlots"));

        assertEquals(8, fields.get("pendingResultCapacity"));

        assertEquals(2, fields.get("occupiedPendingResultSlots"));

        assertEquals(true, fields.get("acceptingWork"));
    }

    @Test
    void shouldAcceptDuplicateAcknowledgement() {

        responder = attempt ->
                jsonReply(
                        200,
                        acknowledgement(
                                snapshot(42L),
                                "DUPLICATE"
                        )
                );

        assertEquals(
                DUPLICATE,
                client.publish(snapshot(42L))
        );

        assertEquals(1, captured.size());
    }

    @Test
    void shouldRetryTemporaryFailureWithIdenticalPayload() {

        responder = attempt -> attempt == 1
                ? jsonReply(503, "{}")
                : jsonReply(
                        200,
                        acknowledgement(
                                snapshot(42L),
                                "DUPLICATE"
                        )
                );

        assertEquals(
                DUPLICATE,
                client.publish(snapshot(42L))
        );

        assertEquals(2, captured.size());

        assertArrayEquals(
                captured.getFirst().body(),
                captured.getLast().body()
        );

        assertEquals(
                captured.getFirst().workerId(),
                captured.getLast().workerId()
        );
    }

    @Test
    void shouldBoundRetriesDuringPersistentOutage() {

        for (int status : List.of(
                408, 429, 500, 502, 503, 504
        )) {

            captured.clear();

            responder = attempt ->
                    jsonReply(status, "{}");

            var exception = assertFailure(
                    RETRIES_EXHAUSTED
            );

            assertEquals(
                    status,
                    exception.httpStatus()
            );

            assertEquals(2, captured.size());

            assertArrayEquals(
                    captured.getFirst().body(),
                    captured.getLast().body()
            );
        }
    }

    @Test
    void shouldRejectPermanentHttpFailuresWithoutRetry() {

        for (int status : List.of(
                302, 400, 401, 403, 404, 409, 413, 415
        )) {

            captured.clear();

            responder = attempt ->
                    jsonReply(status, "{}");

            var exception = assertFailure(
                    HTTP_REJECTED
            );

            assertEquals(
                    status,
                    exception.httpStatus()
            );

            assertEquals(1, captured.size());

            assertEquals(
                    PATH,
                    captured.getFirst().path()
            );
        }
    }

    @Test
    void shouldRejectMalformedAcknowledgementsWithoutRetry() {

        String valid = acknowledgement(
                snapshot(42L),
                "ACCEPTED"
        );

        for (String invalid : List.of(
                "null",
                "{}",
                "[]",
                "invalid",
                valid + "{}",
                valid.replace(
                        "\"heartbeatSequence\": 42",
                        "\"heartbeatSequence\": \"42\""
                ),
                valid.replace(
                        "\"heartbeatSequence\": 42",
                        "\"heartbeatSequence\": 42.0"
                ),
                valid.replace(
                        "\"heartbeatSequence\": 42",
                        "\"heartbeatSequence\": 42,"
                                + "\"heartbeatSequence\": 42"
                ),
                valid.replace(
                        "\"disposition\":",
                        "\"extra\": true,\"disposition\":"
                ),
                valid.replace(
                        "ACCEPTED",
                        "STALE"
                )
        )) {

            captured.clear();

            responder = attempt ->
                    jsonReply(200, invalid);

            var exception = assertFailure(
                    INVALID_ACKNOWLEDGEMENT
            );

            assertEquals(
                    200,
                    exception.httpStatus()
            );

            assertEquals(1, captured.size());
        }

        captured.clear();

        responder = attempt ->
                new Reply(
                        200,
                        "text/plain",
                        valid
                );

        assertFailure(INVALID_ACKNOWLEDGEMENT);

        assertEquals(1, captured.size());
    }

    @Test
    void shouldRejectAcknowledgementForDifferentIdentityOrSequence() {

        String valid = acknowledgement(
                snapshot(42L),
                "ACCEPTED"
        );

        for (String invalid : List.of(
                valid.replace(
                        "worker-1",
                        "worker-2"
                ),
                valid.replace(
                        INSTANCE_ID.toString(),
                        UUID.randomUUID().toString()
                ),
                valid.replace(
                        "\"heartbeatSequence\": 42",
                        "\"heartbeatSequence\": 43"
                )
        )) {

            captured.clear();

            responder = attempt ->
                    jsonReply(200, invalid);

            assertFailure(
                    INVALID_ACKNOWLEDGEMENT
            );

            assertEquals(1, captured.size());
        }
    }

    @Test
    void shouldPreserveFullLongSequencePrecision() {

        var snapshot = snapshot(Long.MAX_VALUE);

        responder = attempt ->
                jsonReply(
                        200,
                        acknowledgement(
                                snapshot,
                                "ACCEPTED"
                        )
                );

        assertEquals(
                ACCEPTED,
                client.publish(snapshot)
        );

        Map<?, ?> fields = mapper.readValue(
                captured.getFirst().body(),
                Map.class
        );

        assertEquals(
                Long.MAX_VALUE,
                fields.get("heartbeatSequence")
        );
    }

    @Test
    void shouldRejectOversizedResponse() {

        responder = attempt ->
                jsonReply(
                        200,
                        "a".repeat(8192)
                );

        assertFailure(
                INVALID_ACKNOWLEDGEMENT
        );

        assertEquals(1, captured.size());
    }

    @Test
    void shouldRejectForeignSnapshotsBeforeNetworkAccess() {

        var foreign = new WorkerPresenceSnapshot(
                "worker-2",
                INSTANCE_ID,
                1L,
                4,
                0,
                8,
                0,
                true
        );

        var staleInstance = new WorkerPresenceSnapshot(
                WORKER,
                UUID.randomUUID(),
                1L,
                4,
                0,
                8,
                0,
                true
        );

        for (var snapshot : List.of(
                foreign,
                staleInstance
        )) {

            var exception = assertThrows(
                    WorkerHeartbeatHttpClient
                            .HeartbeatException.class,

                    () -> client.publish(snapshot)
            );

            assertEquals(
                    INVALID_SNAPSHOT,
                    exception.reason()
            );
        }

        assertTrue(captured.isEmpty());
    }

    @Test
    void shouldRejectUnsafeConnectionConfiguration() {

        for (String invalid : List.of(
                "http://example.com",
                "ftp://127.0.0.1",
                "http://user@127.0.0.1",
                "http://127.0.0.1/path",
                "http://127.0.0.1?query=value",
                "http://127.0.0.1#fragment",
                "http://127.0.0.1:0",
                "/relative"
        )) {

            assertThrows(
                    IllegalArgumentException.class,

                    () -> new WorkerHeartbeatHttpClient(
                            URI.create(invalid),
                            WORKER,
                            INSTANCE_ID,
                            SECRET
                    )
            );
        }

        assertThrows(
                IllegalArgumentException.class,

                () -> new WorkerHeartbeatHttpClient(
                        baseUrl,
                        WORKER,
                        INSTANCE_ID,
                        "invalid-secret"
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> new WorkerHeartbeatHttpClient(
                        baseUrl,
                        WORKER,
                        INSTANCE_ID,
                        SECRET,
                        Duration.ZERO,
                        Duration.ZERO
                )
        );
    }

    @Test
    void shouldPreserveInterruptionAndRejectClosedClient() {

        try {

            Thread.currentThread().interrupt();

            assertFailure(INTERRUPTED);

            assertTrue(
                    Thread.currentThread()
                            .isInterrupted()
            );

        } finally {

            Thread.interrupted();
        }

        client.close();

        client.close();

        assertFailure(CLOSED);

        assertTrue(captured.isEmpty());
    }

    @Test
    void shouldBoundRequestsWhenBackendStopsResponding() {

        client.close();

        client = new WorkerHeartbeatHttpClient(
                baseUrl,
                WORKER,
                INSTANCE_ID,
                SECRET,
                Duration.ofMillis(200),
                Duration.ofMillis(10)
        );

        responder = attempt -> {

            try {

                Thread.sleep(1000);

            } catch (InterruptedException exception) {

                Thread.currentThread().interrupt();
            }

            return jsonReply(
                    200,
                    acknowledgement(
                            snapshot(42L),
                            "ACCEPTED"
                    )
            );
        };

        long started = System.nanoTime();

        var exception = assertFailure(
                RETRIES_EXHAUSTED
        );

        long elapsedMillis =
                TimeUnit.NANOSECONDS.toMillis(
                        System.nanoTime() - started
                );

        assertEquals(0, exception.httpStatus());

        assertTrue(
                elapsedMillis < 3000,
                "Heartbeat timeout exceeded its bounded budget"
        );
    }

    @Test
    void shouldHandleControlledTransportFailuresWithBoundedRetries() {

        for (var scenario :
                WorkerTransportTestSupport.Scenario.values()) {

            var support =
                    new WorkerTransportTestSupport(scenario);

            try (var controlled = support.createClient(
                    () -> new WorkerHeartbeatHttpClient(
                            baseUrl,
                            WORKER,
                            INSTANCE_ID,
                            SECRET,
                            Duration.ofSeconds(2),
                            Duration.ZERO
                    )
            )) {

                var failure = assertThrows(
                        WorkerHeartbeatHttpClient
                                .HeartbeatException.class,
                        () -> controlled.publish(snapshot(42L)),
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

                assertEquals(0, failure.httpStatus());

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

        assertTrue(captured.isEmpty());
    }
}
