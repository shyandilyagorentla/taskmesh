package com.taskmesh.backend.integration;

import com.taskmesh.common.execution.WorkerCancellationPoll;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import java.time.Duration;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(
        webEnvironment =
                SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "server.address=127.0.0.1",
                "taskmesh.worker.registration.credentials="
                        + "cancellation-api-worker:"
                        + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                        + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                        + ",cancellation-api-other:"
                        + "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                        + "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        }
)
@ActiveProfiles("test")
class WorkerCancellationApiIntegrationTest {

    private static final String WORKER =
            "cancellation-api-worker";

    private static final String OTHER =
            "cancellation-api-other";

    private static final String SECRET =
            "a".repeat(64);

    private static final String OTHER_SECRET =
            "b".repeat(64);

    private final UUID instanceId =
            UUID.randomUUID();

    private final JsonMapper mapper =
            JsonMapper.builder().build();

    @Autowired
    private JdbcTemplate jdbc;

    @LocalServerPort
    private int port;

    private Long workerRowId;

    private HttpClient client;

    @BeforeEach
    void setup() {

        assertTestDatabase();

        client = HttpClient.newBuilder()
                .connectTimeout(
                        Duration.ofSeconds(2)
                )
                .followRedirects(
                        HttpClient.Redirect.NEVER
                )
                .version(
                        HttpClient.Version.HTTP_1_1
                )
                .build();
    }

    private void assertTestDatabase() {

        assertEquals(
                "taskmesh_test",

                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                ),

                "Committed fixtures require the test database"
        );
    }

    private void registerWorker(String status) {

        assertTestDatabase();

        assertNull(workerRowId);

        workerRowId = jdbc.queryForObject(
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
                    metadata,
                    last_heartbeat_at
                )
                VALUES (
                    ?, ?, ?, ?,
                    'test',
                    2,
                    0,
                    10,
                    '["SIMULATION"]'::jsonb,
                    '{}'::jsonb,
                    CURRENT_TIMESTAMP
                )
                RETURNING id
                """,

                Long.class,

                WORKER,
                instanceId,
                "Cancellation API Test Worker",
                status
        );

        assertNotNull(workerRowId);
    }

    @AfterEach
    void cleanup() {

        try {

            if (workerRowId != null) {

                assertTestDatabase();

                assertEquals(
                        1,
                        jdbc.update(
                                """
                                DELETE FROM workers
                                WHERE id = ?
                                  AND worker_id = ?
                                  AND instance_id = ?
                                """,
                                workerRowId,
                                WORKER,
                                instanceId
                        )
                );
            }

        } finally {

            if (client != null) {

                client.shutdownNow();
            }
        }
    }

    private HttpResponse<String> send(
            String worker,
            String secret,
            String query,
            String method,
            String body
    ) throws Exception {

        String url =
                "http://127.0.0.1:"
                        + port
                        + WorkerCancellationPoll.PATH;

        if (query != null) {

            url += "?" + query;
        }

        var builder = HttpRequest.newBuilder(
                        URI.create(url)
                )
                .timeout(Duration.ofSeconds(5))
                .header(
                        "Accept",
                        "application/json"
                );

        if (worker != null) {

            builder.header(
                    "X-TaskMesh-Worker-Id",
                    worker
            );
        }

        if (secret != null) {

            builder.header(
                    "X-TaskMesh-Worker-Secret",
                    secret
            );
        }

        if (body == null) {

            builder.method(
                    method,
                    HttpRequest.BodyPublishers.noBody()
            );

        } else {

            builder.header(
                    "Content-Type",
                    "application/json"
            );

            builder.method(
                    method,
                    HttpRequest.BodyPublishers.ofString(body)
            );
        }

        return client.send(
                builder.build(),
                HttpResponse.BodyHandlers.ofString()
        );
    }

    private HttpResponse<String> poll(
            String worker,
            String secret,
            UUID instance
    ) throws Exception {

        return send(
                worker,
                secret,
                "workerInstanceId=" + instance,
                "POST",
                null
        );
    }

    private void assertEmptyResponse(
            HttpResponse<String> response
    ) {

        assertEquals(
                200,
                response.statusCode()
        );

        Map<?, ?> decoded = mapper.readValue(
                response.body(),
                Map.class
        );

        assertEquals(
                WORKER,
                decoded.get("workerId")
        );

        assertEquals(
                instanceId.toString(),
                decoded.get("workerInstanceId")
        );

        assertEquals(
                List.of(),
                decoded.get("commands")
        );

        assertTrue(
                response.headers()
                        .firstValue("Cache-Control")
                        .orElse("")
                        .contains("no-store")
        );
    }

    private Map<String, Object> workerSnapshot() {

        assertNotNull(workerRowId);

        return jdbc.queryForMap(
                """
                SELECT *
                FROM workers
                WHERE id = ?
                """,
                workerRowId
        );
    }

    @Test
    void shouldRejectMissingCredentials()
            throws Exception {

        var response = poll(
                null,
                null,
                instanceId
        );

        assertEquals(
                401,
                response.statusCode()
        );
    }

    @Test
    void shouldRejectInvalidWorkerSecret()
            throws Exception {

        var response = poll(
                WORKER,
                OTHER_SECRET,
                instanceId
        );

        assertEquals(
                401,
                response.statusCode()
        );
    }

    @Test
    void shouldRejectMissingInstanceParameter()
            throws Exception {

        var response = send(
                WORKER,
                SECRET,
                null,
                "POST",
                null
        );

        assertEquals(
                400,
                response.statusCode()
        );
    }

    @Test
    void shouldRejectMalformedAndNilInstanceIds()
            throws Exception {

        var malformed = send(
                WORKER,
                SECRET,
                "workerInstanceId=invalid",
                "POST",
                null
        );

        assertEquals(
                400,
                malformed.statusCode()
        );

        var nil = poll(
                WORKER,
                SECRET,
                new UUID(0L, 0L)
        );

        assertEquals(
                400,
                nil.statusCode()
        );
    }

    @Test
    void shouldRejectDuplicateInstanceParameters()
            throws Exception {

        var response = send(
                WORKER,
                SECRET,
                "workerInstanceId=" + instanceId
                        + "&workerInstanceId=" + instanceId,
                "POST",
                null
        );

        assertEquals(
                400,
                response.statusCode()
        );
    }

    @Test
    void shouldRejectUnexpectedQueryParameters()
            throws Exception {

        var response = send(
                WORKER,
                SECRET,
                "workerInstanceId=" + instanceId
                        + "&workerId=" + OTHER,
                "POST",
                null
        );

        assertEquals(
                400,
                response.statusCode()
        );
    }

    @Test
    void shouldRejectAuthenticatedUnregisteredWorker()
            throws Exception {

        var response = poll(
                OTHER,
                OTHER_SECRET,
                instanceId
        );

        assertEquals(
                409,
                response.statusCode()
        );
    }

    @Test
    void shouldRejectStaleWorkerInstance()
            throws Exception {

        registerWorker("ONLINE");

        var before = workerSnapshot();

        var response = poll(
                WORKER,
                SECRET,
                UUID.randomUUID()
        );

        assertEquals(
                409,
                response.statusCode()
        );

        assertEquals(
                before,
                workerSnapshot()
        );
    }

    @Test
    void shouldRejectForeignWorkerInstance()
            throws Exception {

        registerWorker("ONLINE");

        var before = workerSnapshot();

        var response = poll(
                OTHER,
                OTHER_SECRET,
                instanceId
        );

        assertEquals(
                409,
                response.statusCode()
        );

        assertEquals(
                before,
                workerSnapshot()
        );
    }

    @Test
    void shouldReturnEmptyReadOnlyResponseForOnlineWorker()
            throws Exception {

        registerWorker("ONLINE");

        var before = workerSnapshot();

        assertEmptyResponse(
                poll(WORKER, SECRET, instanceId)
        );

        assertEmptyResponse(
                poll(WORKER, SECRET, instanceId)
        );

        assertEquals(
                before,
                workerSnapshot()
        );
    }

    @Test
    void shouldReturnEmptyResponseForDrainingWorker()
            throws Exception {

        registerWorker("DRAINING");

        var before = workerSnapshot();

        assertEmptyResponse(
                poll(WORKER, SECRET, instanceId)
        );

        assertEquals(
                before,
                workerSnapshot()
        );
    }

    @Test
    void shouldRejectRegisteringWorker()
            throws Exception {

        registerWorker("REGISTERING");

        var response = poll(
                WORKER,
                SECRET,
                instanceId
        );

        assertEquals(
                409,
                response.statusCode()
        );
    }


    private HttpResponse<String> sendChunkedCancellationPoll(
            String body
    ) throws Exception {

        byte[] bytes = body.getBytes(
                java.nio.charset.StandardCharsets.UTF_8
        );

        var publisher =
                HttpRequest.BodyPublishers.ofInputStream(
                        () -> new java.io.ByteArrayInputStream(
                                bytes
                        )
                );

        /*
         * An unknown-length publisher causes the
         * HTTP/1.1 client to use chunked framing.
         */

        assertEquals(
                -1L,
                publisher.contentLength()
        );

        var request = HttpRequest.newBuilder(
                        URI.create(
                                "http://127.0.0.1:"
                                        + port
                                        + WorkerCancellationPoll.PATH
                                        + "?workerInstanceId="
                                        + instanceId
                        )
                )
                .version(
                        HttpClient.Version.HTTP_1_1
                )
                .timeout(Duration.ofSeconds(5))
                .header(
                        "Accept",
                        "application/json"
                )
                .header(
                        "Content-Type",
                        "application/json"
                )
                .header(
                        "X-TaskMesh-Worker-Id",
                        WORKER
                )
                .header(
                        "X-TaskMesh-Worker-Secret",
                        SECRET
                )
                .POST(publisher)
                .build();

        return client.send(
                request,
                HttpResponse.BodyHandlers.ofString()
        );
    }

    private void assertChunkedCancellationPollRejected(
            String body
    ) throws Exception {

        registerWorker("ONLINE");

        var before = workerSnapshot();

        assertEmptyResponse(
                poll(WORKER, SECRET, instanceId)
        );

        var rejected =
                sendChunkedCancellationPoll(body);

        assertEquals(
                400,

                rejected.statusCode(),

                "Chunked request framing must be rejected"
        );

        assertEquals(
                before,
                workerSnapshot()
        );

        /*
         * Rejection must not damage the legitimate
         * authenticated cancellation polling path.
         */

        assertEmptyResponse(
                poll(WORKER, SECRET, instanceId)
        );

        assertEquals(
                before,
                workerSnapshot()
        );
    }

    @Test
    void shouldRejectNonemptyChunkedCancellationPoll()
            throws Exception {

        assertChunkedCancellationPollRejected("{}");
    }

    @Test
    void shouldRejectEmptyChunkedCancellationPoll()
            throws Exception {

        assertChunkedCancellationPollRejected("");
    }

    @Test
    void shouldRejectGetRequestsAndUnexpectedBodies()
            throws Exception {

        registerWorker("ONLINE");

        var before = workerSnapshot();

        // Confirm that the same credentials and instance
        // authorize the permitted POST operation.
        assertEmptyResponse(
                poll(WORKER, SECRET, instanceId)
        );

        var get = send(
                WORKER,
                SECRET,
                "workerInstanceId=" + instanceId,
                "GET",
                null
        );

        assertEquals(
                401,
                get.statusCode(),
                "GET must remain inaccessible under the "
                        + "existing worker security policy"
        );

        var body = send(
                WORKER,
                SECRET,
                "workerInstanceId=" + instanceId,
                "POST",
                "{}"
        );

        assertEquals(
                400,
                body.statusCode()
        );

        assertEquals(
                before,
                workerSnapshot(),
                "Rejected requests must not modify worker state"
        );

        // Ensure authorized polling remains available.
        assertEmptyResponse(
                poll(WORKER, SECRET, instanceId)
        );
    }
}
