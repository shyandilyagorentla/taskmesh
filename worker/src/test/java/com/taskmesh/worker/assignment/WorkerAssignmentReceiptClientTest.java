package com.taskmesh.worker.assignment;

import com.sun.net.httpserver.HttpServer;

import com.taskmesh.common.domain.JobType;

import com.taskmesh.common.event.EventJsonCodec;
import com.taskmesh.common.event.ExecutionAssignmentEvent;
import com.taskmesh.common.event.ExecutionAssignmentPayload;
import com.taskmesh.common.event.KafkaTopic;

import com.taskmesh.worker.assignment
        .WorkerAssignmentReceiver.Delivery;

import com.taskmesh.worker.assignment
        .WorkerAssignmentReceiver.Disposition;

import com.taskmesh.worker.assignment
        .WorkerAssignmentReceiptClient.ReceiptException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;

import java.net.InetSocketAddress;
import java.net.URI;

import java.nio.charset.StandardCharsets;

import java.time.Instant;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

import static org.junit.jupiter.api.Assertions.*;

class WorkerAssignmentReceiptClientTest {

    private static final String WORKER_ID =
            "worker-1";

    private static final String SECRET =
            "a".repeat(64);

    private static final String TOPIC =
            KafkaTopic.ASSIGNMENTS.topicName();

    private static final String PATH =
            "/api/internal/workers/assignments/receipt";

    private final UUID instanceId =
            UUID.randomUUID();

    private final UUID executionId =
            UUID.randomUUID();

    private final EventJsonCodec codec =
            new EventJsonCodec();

    private final JsonMapper mapper =
            JsonMapper.builder().build();

    private final List<Long> delays =
            new ArrayList<>();

    private final AtomicInteger calls =
            new AtomicInteger();

    private final List<CapturedRequest> captured =
            new CopyOnWriteArrayList<>();

    private HttpServer server;

    private URI origin;

    private WorkerAssignmentReceiptClient client;

    private Delivery delivery;

    private record CapturedRequest(
            String method,
            String workerId,
            String secret,
            String body
    ) {}

    private record Reply(
            int status,
            String body
    ) {}

    @BeforeEach
    void initialize() throws IOException {

        server = HttpServer.create(
                new InetSocketAddress(
                        "127.0.0.1",
                        0
                ),
                0
        );

        server.start();

        origin = URI.create(
                "http://127.0.0.1:"
                        + server.getAddress().getPort()
        );

        client = new WorkerAssignmentReceiptClient(
                origin,
                WORKER_ID,
                instanceId,
                SECRET,
                delays::add
        );

        delivery = delivery(
                WORKER_ID,
                instanceId
        );
    }

    @AfterEach
    void cleanup() {

        Thread.interrupted();

        if (client != null) {
            client.close();
        }

        if (server != null) {
            server.stop(0);
        }
    }

    private Delivery delivery(
            String targetWorker,
            UUID targetInstance
    ) {

        var assignment =
                new ExecutionAssignmentPayload(
                        executionId,
                        15L,
                        targetWorker,
                        targetInstance,
                        JobType.SIMULATION,
                        3L
                );

        var event =
                ExecutionAssignmentEvent.create(
                        assignment,
                        Instant.parse(
                                "2026-12-23T00:00:00Z"
                        )
                );

        return new Delivery(
                event,
                assignment,
                TOPIC,
                executionId.toString(),
                1,
                25L
        );
    }

    private String response(
            String disposition
    ) {

        return response(
                delivery.event().eventId(),
                WORKER_ID,
                instanceId,
                disposition
        );
    }

    private String response(
            UUID eventId,
            String workerId,
            UUID workerInstance,
            String disposition
    ) {

        return mapper.writeValueAsString(
                Map.of(
                        "eventId", eventId.toString(),
                        "workerId", workerId,
                        "workerInstanceId",
                        workerInstance.toString(),
                        "disposition", disposition
                )
        );
    }

    private void serve(
            IntFunction<Reply> responses
    ) {

        server.createContext(PATH, exchange -> {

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
                                )
                        )
                );

                Reply reply =
                        responses.apply(attempt);

                byte[] bytes =
                        reply.body().getBytes(
                                StandardCharsets.UTF_8
                        );

                exchange.getResponseHeaders().set(
                        "Content-Type",
                        "application/json"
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
        });
    }

    @Test
    void shouldSendAuthenticatedAssignmentReceipt() {

        serve(attempt -> new Reply(
                200,
                response("DURABLY_QUEUED")
        ));

        assertEquals(
                Disposition.DURABLY_QUEUED,
                client.handle(delivery)
        );

        assertEquals(1, calls.get());

        var sent = captured.getFirst();

        assertEquals("POST", sent.method());

        assertEquals(
                WORKER_ID,
                sent.workerId()
        );

        assertEquals(
                SECRET,
                sent.secret()
        );

        assertFalse(
                sent.body().contains(SECRET)
        );

        var body = mapper.readTree(sent.body());

        assertEquals(
                TOPIC,
                body.get("topic").asText()
        );

        assertEquals(
                executionId.toString(),
                body.get("partitionKey").asText()
        );

        assertEquals(
                1,
                body.get("partition").asInt()
        );

        assertEquals(
                25L,
                body.get("offset").asLong()
        );

        assertEquals(
                delivery.event(),
                codec.decode(
                        body.get("eventJson").asText()
                )
        );

        assertTrue(delays.isEmpty());
    }

    @Test
    void shouldAcceptEveryConfirmedDurableDisposition() {

        var dispositions = Disposition.values();

        serve(attempt -> new Reply(
                200,
                response(
                        dispositions[attempt - 1].name()
                )
        ));

        for (Disposition disposition : dispositions) {

            assertEquals(
                    disposition,
                    client.handle(delivery)
            );
        }

        assertEquals(
                dispositions.length,
                calls.get()
        );
    }

    @Test
    void shouldRetryTransientFailuresWithIdenticalReceipt() {

        serve(attempt -> {

            if (attempt == 1) {

                return new Reply(
                        503,
                        "temporarily unavailable"
                );
            }

            if (attempt == 2) {

                return new Reply(
                        502,
                        "controlled gateway failure"
                );
            }

            return new Reply(
                    200,
                    response("DURABLE_DUPLICATE")
            );
        });

        assertEquals(
                Disposition.DURABLE_DUPLICATE,
                client.handle(delivery)
        );

        assertEquals(3, calls.get());

        assertEquals(
                List.of(250L, 500L),
                delays
        );

        for (var request : captured) {

            assertEquals(
                    captured.getFirst(),
                    request
            );
        }
    }

    @Test
    void shouldExhaustBoundedRetryBudget() {

        serve(attempt -> new Reply(
                503,
                "controlled failure"
        ));

        assertThrows(
                ReceiptException.class,
                () -> client.handle(delivery)
        );

        assertEquals(4, calls.get());

        assertEquals(
                List.of(250L, 500L, 1000L),
                delays
        );
    }

    @Test
    void shouldNotRetryPermanentHttpFailures() {

        var statuses =
                List.of(400, 401, 403, 409);

        serve(attempt -> new Reply(
                statuses.get(attempt - 1),
                "rejected"
        ));

        for (int status : statuses) {

            var failure = assertThrows(
                    ReceiptException.class,
                    () -> client.handle(delivery)
            );

            assertTrue(
                    failure.getMessage().contains(
                            Integer.toString(status)
                    )
            );
        }

        assertEquals(4, calls.get());

        assertTrue(delays.isEmpty());
    }

    @Test
    void shouldRejectMismatchedResponseIdentities() {

        var bodies = List.of(

                response(
                        UUID.randomUUID(),
                        WORKER_ID,
                        instanceId,
                        "DURABLY_QUEUED"
                ),

                response(
                        delivery.event().eventId(),
                        "worker-2",
                        instanceId,
                        "DURABLY_QUEUED"
                ),

                response(
                        delivery.event().eventId(),
                        WORKER_ID,
                        UUID.randomUUID(),
                        "DURABLY_QUEUED"
                )
        );

        serve(attempt -> new Reply(
                200,
                bodies.get(attempt - 1)
        ));

        for (int index = 0;
             index < bodies.size();
             index++) {

            assertThrows(
                    ReceiptException.class,
                    () -> client.handle(delivery)
            );
        }

        assertEquals(3, calls.get());

        assertTrue(delays.isEmpty());
    }

    @Test
    void shouldRejectMalformedOrUnexpectedResponseFields() {

        String valid =
                response("DURABLY_QUEUED");

        var bodies = List.of(
                "invalid-json",
                "{}",
                valid + "{}",
                "{\"disposition\":\"DURABLE_DUPLICATE\","
                        + valid.substring(1),
                "{\"unexpected\":true,"
                        + valid.substring(1)
        );

        serve(attempt -> new Reply(
                200,
                bodies.get(attempt - 1)
        ));

        for (int index = 0;
             index < bodies.size();
             index++) {

            assertThrows(
                    ReceiptException.class,
                    () -> client.handle(delivery)
            );
        }

        assertEquals(
                bodies.size(),
                calls.get()
        );

        assertTrue(delays.isEmpty());
    }

    @Test
    void shouldRejectUnknownReceiptDisposition() {

        serve(attempt -> new Reply(
                200,
                response("UNKNOWN")
        ));

        assertThrows(
                ReceiptException.class,
                () -> client.handle(delivery)
        );

        assertEquals(1, calls.get());

        assertTrue(delays.isEmpty());
    }

    @Test
    void shouldRejectInvalidDeliveryBeforeNetworkCall() {

        assertThrows(
                IllegalArgumentException.class,
                () -> client.handle(
                        delivery(
                                "worker-2",
                                instanceId
                        )
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> client.handle(
                        delivery(
                                WORKER_ID,
                                UUID.randomUUID()
                        )
                )
        );

        var invalidOffset = new Delivery(
                delivery.event(),
                delivery.assignment(),
                delivery.topic(),
                delivery.partitionKey(),
                delivery.partition(),
                -1L
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> client.handle(invalidOffset)
        );

        assertEquals(0, calls.get());
    }

    @Test
    void shouldRejectInvalidOriginsAndCredentials() {

        for (String address : List.of(
                "http://example.com",
                "https://example.com/api",
                "https://user@example.com",
                "https://example.com?query=true",
                "file:///tmp/receipt"
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> new WorkerAssignmentReceiptClient(
                            URI.create(address),
                            WORKER_ID,
                            instanceId,
                            SECRET
                    )
            );
        }

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerAssignmentReceiptClient(
                        origin,
                        WORKER_ID,
                        instanceId,
                        "invalid-secret"
                )
        );

        assertEquals(0, calls.get());
    }

    @Test
    void shouldRejectOversizedResponse() {

        serve(attempt -> new Reply(
                200,
                "a".repeat(8193)
        ));

        assertThrows(
                ReceiptException.class,
                () -> client.handle(delivery)
        );

        assertTrue(calls.get() >= 1);

        assertTrue(calls.get() <= 4);
    }

    @Test
    void shouldPreserveThreadInterruption() {

        Thread.currentThread().interrupt();

        try {

            assertThrows(
                    ReceiptException.class,
                    () -> client.handle(delivery)
            );

            assertTrue(
                    Thread.currentThread().isInterrupted()
            );

            assertEquals(0, calls.get());

        } finally {

            Thread.interrupted();
        }
    }

    @Test
    void shouldNeverFollowHttpRedirects() {

        AtomicInteger redirected =
                new AtomicInteger();

        server.createContext(
                "/redirected",
                exchange -> {

                    redirected.incrementAndGet();

                    exchange.sendResponseHeaders(
                            200,
                            -1
                    );

                    exchange.close();
                }
        );

        server.createContext(PATH, exchange -> {

            calls.incrementAndGet();

            exchange.getResponseHeaders().set(
                    "Location",
                    origin.resolve(
                            "/redirected"
                    ).toString()
            );

            exchange.sendResponseHeaders(
                    307,
                    -1
            );

            exchange.close();
        });

        assertThrows(
                ReceiptException.class,
                () -> client.handle(delivery)
        );

        assertEquals(1, calls.get());

        assertEquals(0, redirected.get());

        assertTrue(delays.isEmpty());
    }
}
