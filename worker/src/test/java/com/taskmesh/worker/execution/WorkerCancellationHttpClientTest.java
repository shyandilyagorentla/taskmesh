package com.taskmesh.worker.execution;

import com.sun.net.httpserver.HttpServer;
import com.taskmesh.common.execution.WorkerCancellationPoll;

import org.junit.jupiter.api.*;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class WorkerCancellationHttpClientTest {

    private static final String WORKER = "worker-1";

    private static final String SECRET = "a".repeat(64);

    private static final UUID INSTANCE =
            UUID.randomUUID();

    private static final UUID EXECUTION =
            UUID.randomUUID();

    private record Captured(
            String method,
            String path,
            String query,
            String workerId,
            String secret,
            int bodyLength
    ) {}

    private final AtomicReference<Captured> captured =
            new AtomicReference<>();

    private HttpServer server;

    private WorkerCancellationHttpClient client;

    private URI baseUrl;

    private volatile int status = 200;

    private volatile String contentType =
            "application/json";

    private volatile String body;

    @BeforeEach
    void setup() throws Exception {

        body = validResponse(
                WORKER,
                INSTANCE,
                "[" + command() + "]"
        );

        server = HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0),
                0
        );

        server.createContext("/", exchange -> {

            try {

                captured.set(new Captured(
                        exchange.getRequestMethod(),
                        exchange.getRequestURI().getPath(),
                        exchange.getRequestURI().getQuery(),
                        exchange.getRequestHeaders()
                                .getFirst("X-TaskMesh-Worker-Id"),
                        exchange.getRequestHeaders()
                                .getFirst("X-TaskMesh-Worker-Secret"),
                        exchange.getRequestBody()
                                .readNBytes(1024).length
                ));

                exchange.getResponseHeaders().set(
                        "Content-Type",
                        contentType
                );

                if (status == 302) {

                    exchange.getResponseHeaders().set(
                            "Location",
                            "/unexpected"
                    );
                }

                byte[] bytes = body.getBytes(
                        StandardCharsets.UTF_8
                );

                exchange.sendResponseHeaders(
                        status,
                        bytes.length
                );

                exchange.getResponseBody().write(bytes);

            } finally {

                exchange.close();
            }
        });

        server.start();

        baseUrl = URI.create(
                "http://127.0.0.1:"
                        + server.getAddress().getPort()
        );

        client = new WorkerCancellationHttpClient(
                baseUrl,
                WORKER,
                INSTANCE,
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

    private String command() {

        return """
                {
                  "executionId":"%s",
                  "attemptId":10,
                  "fencingToken":20
                }
                """.formatted(EXECUTION);
    }

    private String validResponse(
            String worker,
            UUID instance,
            String commands
    ) {

        return """
                {
                  "workerId":"%s",
                  "workerInstanceId":"%s",
                  "commands":%s
                }
                """.formatted(
                        worker,
                        instance,
                        commands
                );
    }

    @Test
    void shouldSendAuthenticatedPollAndDecodeCommand() {

        var response = client.poll();

        assertEquals(WORKER, response.workerId());
        assertEquals(INSTANCE, response.workerInstanceId());

        assertEquals(
                List.of(
                        new WorkerCancellationPoll.Command(
                                EXECUTION, 10L, 20L
                        )
                ),
                response.commands()
        );

        var request = captured.get();

        assertEquals("POST", request.method());

        assertEquals(
                WorkerCancellationPoll.PATH,
                request.path()
        );

        assertEquals(
                "workerInstanceId=" + INSTANCE,
                request.query()
        );

        assertEquals(WORKER, request.workerId());

        assertTrue(
                SECRET.equals(request.secret()),
                "Missing or incorrect worker credential"
        );

        assertEquals(0, request.bodyLength());
    }

    @Test
    void shouldAcceptEmptyResponse() {

        body = validResponse(
                WORKER, INSTANCE, "[]"
        );

        assertTrue(client.poll().commands().isEmpty());
    }

    @Test
    void shouldRejectForeignWorkerResponse() {

        body = validResponse(
                "worker-2",
                INSTANCE,
                "[" + command() + "]"
        );

        assertThrows(
                IllegalStateException.class,
                client::poll
        );
    }

    @Test
    void shouldRejectForeignWorkerInstance() {

        body = validResponse(
                WORKER,
                UUID.randomUUID(),
                "[" + command() + "]"
        );

        assertThrows(
                IllegalStateException.class,
                client::poll
        );
    }

    @Test
    void shouldRejectInvalidOwnershipNumbers() {

        body = validResponse(
                WORKER,
                INSTANCE,
                "[" + command().replace(
                        "\"attemptId\":10",
                        "\"attemptId\":0"
                ) + "]"
        );

        assertThrows(
                IllegalStateException.class,
                client::poll
        );

        body = validResponse(
                WORKER,
                INSTANCE,
                "[" + command().replace(
                        "\"attemptId\":10",
                        "\"attemptId\":10.5"
                ) + "]"
        );

        assertThrows(
                IllegalStateException.class,
                client::poll
        );
    }

    @Test
    void shouldRejectDuplicateExecutionCommands() {

        body = validResponse(
                WORKER,
                INSTANCE,
                "[" + command() + "," + command() + "]"
        );

        assertThrows(
                IllegalStateException.class,
                client::poll
        );
    }

    @Test
    void shouldRejectNonSuccessfulHttpResponse() {

        for (int rejected : List.of(
                400, 401, 403, 409, 429, 503
        )) {

            status = rejected;

            assertThrows(
                    IllegalStateException.class,
                    client::poll
            );
        }
    }

    @Test
    void shouldNotFollowRedirects() {

        status = 302;

        assertThrows(
                IllegalStateException.class,
                client::poll
        );

        assertEquals(
                WorkerCancellationPoll.PATH,
                captured.get().path()
        );
    }

    @Test
    void shouldRejectOversizedResponse() {

        body = "x".repeat(20_000);

        assertThrows(
                IllegalStateException.class,
                client::poll
        );
    }

    @Test
    void shouldRejectInvalidJsonProtocol() {

        String original = body;

        contentType = "text/plain";

        assertThrows(
                IllegalStateException.class,
                client::poll
        );

        contentType = "application/json";

        body = original + "{}";

        assertThrows(
                IllegalStateException.class,
                client::poll
        );

        body = original.replace(
                "\"workerId\":\"worker-1\"",
                "\"workerId\":\"worker-1\","
                        + "\"workerId\":\"worker-1\""
        );

        assertThrows(
                IllegalStateException.class,
                client::poll
        );
    }

    @Test
    void shouldRejectInsecureRemoteBackend() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerCancellationHttpClient(
                        URI.create("http://example.com"),
                        WORKER,
                        INSTANCE,
                        SECRET
                )
        );
    }

    @Test
    void shouldRejectPollingAfterClose() {

        client.close();

        assertThrows(
                IllegalStateException.class,
                client::poll
        );

        assertNull(captured.get());
    }
}
