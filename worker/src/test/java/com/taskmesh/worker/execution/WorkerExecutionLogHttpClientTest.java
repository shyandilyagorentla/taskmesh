package com.taskmesh.worker.execution;

import com.sun.net.httpserver.HttpServer;

import com.taskmesh.common.execution.WorkerExecutionLogReceipt;
import com.taskmesh.common.execution.WorkerExecutionLogReceiptCodec;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import java.net.InetSocketAddress;
import java.net.URI;

import java.time.Duration;

import java.util.Arrays;
import java.util.UUID;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

import static com.taskmesh.worker.execution
        .WorkerExecutionLogHttpClient.Delivery.*;

class WorkerExecutionLogHttpClientTest {

    private static final String WORKER =
            "worker-log-http-test";

    private static final String SECRET =
            "a".repeat(64);

    private final UUID instanceId =
            UUID.randomUUID();

    private final WorkerExecutionLogReceiptCodec codec =
            new WorkerExecutionLogReceiptCodec();

    private final AtomicInteger calls =
            new AtomicInteger();

    private final AtomicReference<byte[]> body =
            new AtomicReference<>();

    private final AtomicReference<String> credential =
            new AtomicReference<>();

    private final AtomicReference<String> workerHeader =
            new AtomicReference<>();

    private volatile int status = 200;

    private volatile byte[] responseBody;

    private volatile String contentType =
            "application/json";

    private HttpServer server;

    private URI backend;

    private final WorkerExecutionLogReceipt receipt =
            request(instanceId);

    private WorkerExecutionLogReceipt request(
            UUID instance
    ) {

        return new WorkerExecutionLogReceipt(

                UUID.randomUUID(),

                UUID.randomUUID(),

                UUID.randomUUID(),

                20L,

                42L,

                1,

                WORKER,

                instance,

                100L,

                4L
        );
    }

    @BeforeEach
    void startServer() throws IOException {

        responseBody = codec.encodeAcknowledgment(
                new WorkerExecutionLogReceipt.Acknowledgment(

                        receipt.batchId(),

                        WorkerExecutionLogReceipt.Disposition
                                .DURABLY_RECEIVED
                )
        );

        server = HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0),
                0
        );

        server.createContext(
                WorkerExecutionLogReceipt.PATH,
                exchange -> {

                    try (exchange) {

                        calls.incrementAndGet();

                        body.set(
                                exchange.getRequestBody()
                                        .readAllBytes()
                        );

                        credential.set(
                                exchange.getRequestHeaders()
                                        .getFirst(
                                                "X-TaskMesh-Worker-Secret"
                                        )
                        );

                        workerHeader.set(
                                exchange.getRequestHeaders()
                                        .getFirst(
                                                "X-TaskMesh-Worker-Id"
                                        )
                        );

                        exchange.getResponseHeaders()
                                .set(
                                        "Content-Type",
                                        contentType
                                );

                        if (status == 307) {

                            exchange.getResponseHeaders()
                                    .set(
                                            "Location",
                                            "/redirect-target"
                                    );
                        }

                        byte[] response = responseBody;

                        exchange.sendResponseHeaders(
                                status,
                                response.length
                        );

                        exchange.getResponseBody()
                                .write(response);
                    }
                }
        );

        server.createContext(
                "/redirect-target",
                exchange -> {

                    try (exchange) {

                        calls.incrementAndGet();

                        exchange.sendResponseHeaders(
                                500, -1
                        );
                    }
                }
        );

        server.start();

        backend = URI.create(
                "http://127.0.0.1:"
                + server.getAddress().getPort()
        );
    }

    @AfterEach
    void stopServer() {

        if (server != null) {

            server.stop(0);
        }
    }

    private WorkerExecutionLogHttpClient client() {

        return new WorkerExecutionLogHttpClient(

                backend,

                WORKER,

                instanceId,

                SECRET,

                Duration.ofSeconds(3)
        );
    }

    @Test
    void shouldDeliverIdentityOnlyReceiptWithWorkerCredentials() {

        try (var client = client()) {

            assertEquals(
                    ACKNOWLEDGED,
                    client.deliver(receipt)
            );

            assertEquals(
                    receipt,
                    codec.decode(body.get())
            );

            assertEquals(WORKER, workerHeader.get());

            assertTrue(
                    SECRET.equals(credential.get()),
                    "Expected test credential"
            );

            assertEquals(1, calls.get());
        }
    }

    @Test
    void shouldAcceptDurableDuplicateAcknowledgment() {

        responseBody = codec.encodeAcknowledgment(
                new WorkerExecutionLogReceipt.Acknowledgment(

                        receipt.batchId(),

                        WorkerExecutionLogReceipt.Disposition
                                .DURABLE_DUPLICATE
                )
        );

        try (var client = client()) {

            assertEquals(
                    ACKNOWLEDGED,
                    client.deliver(receipt)
            );
        }
    }

    @Test
    void shouldClassifyTemporaryAndPermanentHttpFailures() {

        try (var client = client()) {

            for (int temporary : new int[]{
                    408, 429, 500, 503
            }) {

                status = temporary;

                assertEquals(
                        RETRY,
                        client.deliver(receipt)
                );
            }

            for (int permanent : new int[]{
                    400, 401, 403, 409, 413
            }) {

                status = permanent;

                assertEquals(
                        REJECTED,
                        client.deliver(receipt)
                );
            }
        }
    }

    @Test
    void shouldRetryInvalidAndOversizedAcknowledgments() {

        byte[] valid = responseBody;

        try (var client = client()) {

            responseBody = codec.encodeAcknowledgment(
                    new WorkerExecutionLogReceipt.Acknowledgment(

                            UUID.randomUUID(),

                            WorkerExecutionLogReceipt.Disposition
                                    .DURABLY_RECEIVED
                    )
            );

            assertEquals(
                    RETRY,
                    client.deliver(receipt)
            );

            responseBody = new byte[
                    WorkerExecutionLogReceiptCodec.MAX_ACK_BYTES + 1
            ];

            Arrays.fill(responseBody, (byte) 'x');

            assertEquals(
                    RETRY,
                    client.deliver(receipt)
            );

            responseBody = valid;

            contentType = "text/plain";

            assertEquals(
                    RETRY,
                    client.deliver(receipt)
            );

            contentType = "application/json";

            assertEquals(
                    ACKNOWLEDGED,
                    client.deliver(receipt)
            );
        }
    }

    @Test
    void shouldNotFollowRedirectOrSubmitForeignInstance() {

        try (var client = client()) {

            assertEquals(

                    REJECTED,

                    client.deliver(
                            request(UUID.randomUUID())
                    )
            );

            assertEquals(0, calls.get());

            status = 307;

            assertEquals(
                    REJECTED,
                    client.deliver(receipt)
            );

            assertEquals(1, calls.get());
        }
    }

    @Test
    void shouldRequireHttpsForRemoteWorkersAndRejectDeliveryAfterClose() {

        assertThrows(

                IllegalArgumentException.class,

                () -> new WorkerExecutionLogHttpClient(

                        URI.create("http://example.invalid"),

                        WORKER,

                        instanceId,

                        SECRET
                )
        );

        try (var client = client()) {

            client.close();

            assertEquals(
                    RETRY,
                    client.deliver(receipt)
            );

            assertEquals(0, calls.get());
        }
    }
}
