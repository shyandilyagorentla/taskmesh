package com.taskmesh.worker.execution;

import com.taskmesh.common.execution.WorkerCancellationPoll;

import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import java.time.Duration;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class WorkerCancellationHttpClient
        implements AutoCloseable {

    private static final int MAX_BODY_BYTES = 16_384;

    private static final Set<String> RESPONSE_FIELDS =
            Set.of(
                    "workerId",
                    "workerInstanceId",
                    "commands"
            );

    private static final Set<String> COMMAND_FIELDS =
            Set.of(
                    "executionId",
                    "attemptId",
                    "fencingToken"
            );

    private final URI endpoint;

    private final String workerId;

    private final UUID instanceId;

    private final String secret;

    private final HttpClient client;

    private final AtomicBoolean closed =
            new AtomicBoolean();

    private final JsonMapper mapper =
            JsonMapper.builder()
                    .enable(
                            StreamReadFeature
                                    .STRICT_DUPLICATE_DETECTION
                    )
                    .enable(
                            DeserializationFeature
                                    .FAIL_ON_TRAILING_TOKENS
                    )
                    .build();

    public WorkerCancellationHttpClient(
            URI backendUrl,
            String workerId,
            UUID instanceId,
            String secret
    ) {

        WorkerCancellationPoll.validateWorkerIdentity(
                workerId,
                instanceId
        );

        if (secret == null
                || !secret.matches("[a-f0-9]{64}")) {

            throw new IllegalArgumentException(
                    "Invalid worker credential"
            );
        }

        this.endpoint = validateEndpoint(
                backendUrl,
                instanceId
        );

        this.workerId = workerId;

        this.instanceId = instanceId;

        this.secret = secret;

        this.client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .followRedirects(HttpClient.Redirect.NEVER)
                .version(HttpClient.Version.HTTP_1_1)
                .build();
    }

    private static URI validateEndpoint(
            URI base,
            UUID instanceId
    ) {

        Objects.requireNonNull(base);

        String scheme = base.getScheme();

        String host = base.getHost();

        boolean loopback = host != null
                && (
                        host.equalsIgnoreCase("localhost")
                        || host.equals("127.0.0.1")
                        || host.equals("[::1]")
                        || host.equals("::1")
                );

        boolean allowedScheme =
                "https".equalsIgnoreCase(scheme)
                        || (
                                "http".equalsIgnoreCase(scheme)
                                && loopback
                        );

        if (!allowedScheme
                || host == null
                || base.getUserInfo() != null
                || base.getQuery() != null
                || base.getFragment() != null
                || base.getPort() == 0
                || base.getPort() > 65535
                || !(
                        "".equals(base.getRawPath())
                        || "/".equals(base.getRawPath())
                )) {

            throw new IllegalArgumentException(
                    "Invalid cancellation backend URL"
            );
        }

        return base.resolve(
                WorkerCancellationPoll.PATH
                        + "?workerInstanceId="
                        + instanceId
        );
    }

    public WorkerCancellationPoll.Response poll() {

        ensureUsable();

        var request = HttpRequest.newBuilder(endpoint)
                .timeout(Duration.ofSeconds(2))
                .header(
                        "Accept",
                        "application/json"
                )
                .header(
                        "X-TaskMesh-Worker-Id",
                        workerId
                )
                .header(
                        "X-TaskMesh-Worker-Secret",
                        secret
                )
                .POST(
                        HttpRequest.BodyPublishers.noBody()
                )
                .build();

        var future = client.sendAsync(
                request,
                responseInfo ->
                        new LimitedBodySubscriber(
                                MAX_BODY_BYTES
                        )
        );

        HttpResponse<byte[]> response;

        try {

            response = future.get(
                    2,
                    TimeUnit.SECONDS
            );

        } catch (InterruptedException exception) {

            future.cancel(true);

            Thread.currentThread().interrupt();

            throw new IllegalStateException(
                    "Cancellation polling interrupted"
            );

        } catch (TimeoutException
                 | ExecutionException exception) {

            future.cancel(true);

            throw new IllegalStateException(
                    "Cancellation polling transport failed"
            );
        }

        ensureUsable();

        if (response.statusCode() != 200) {

            throw new IllegalStateException(
                    "Cancellation polling HTTP rejection: "
                            + response.statusCode()
            );
        }

        return decode(response);
    }

    private WorkerCancellationPoll.Response decode(
            HttpResponse<byte[]> response
    ) {

        try {

            var types = response.headers()
                    .allValues("Content-Type");

            if (types.size() != 1
                    || !types.getFirst()
                            .split(";", 2)[0]
                            .trim()
                            .equalsIgnoreCase(
                                    "application/json"
                            )) {

                throw new IllegalArgumentException();
            }

            String json = StandardCharsets.UTF_8
                    .newDecoder()
                    .decode(
                            ByteBuffer.wrap(response.body())
                    )
                    .toString();

            Map<?, ?> fields = mapper.readValue(
                    json,
                    Map.class
            );

            if (fields == null
                    || !fields.keySet().equals(RESPONSE_FIELDS)
                    || !workerId.equals(
                            fields.get("workerId")
                    )
                    || !instanceId.toString().equals(
                            fields.get("workerInstanceId")
                    )) {

                throw new IllegalArgumentException();
            }

            if (!(fields.get("commands")
                    instanceof List<?> commands)
                    || commands.size()
                        > WorkerCancellationPoll.MAX_COMMANDS) {

                throw new IllegalArgumentException();
            }

            var result =
                    new ArrayList<
                            WorkerCancellationPoll.Command
                    >();

            for (Object value : commands) {

                if (!(value instanceof Map<?, ?> command)
                        || !command.keySet().equals(
                                COMMAND_FIELDS
                        )) {

                    throw new IllegalArgumentException();
                }

                if (!(command.get("executionId")
                        instanceof String executionId)) {

                    throw new IllegalArgumentException();
                }

                UUID parsed = UUID.fromString(executionId);

                if (!parsed.toString().equals(executionId)) {

                    throw new IllegalArgumentException();
                }

                result.add(
                        new WorkerCancellationPoll.Command(
                                parsed,
                                ownershipNumber(
                                        command.get("attemptId")
                                ),
                                ownershipNumber(
                                        command.get("fencingToken")
                                )
                        )
                );
            }

            // Validate the entire response before
            // allowing any command to be delivered.
            return new WorkerCancellationPoll.Response(
                    workerId,
                    instanceId,
                    result
            );

        } catch (IOException | RuntimeException exception) {

            // Never expose raw response bodies or credentials.
            throw new IllegalStateException(
                    "Invalid cancellation polling response"
            );
        }
    }

    private static long ownershipNumber(Object value) {

        if (!(value instanceof Integer)
                && !(value instanceof Long)) {

            throw new IllegalArgumentException();
        }

        long number = ((Number) value).longValue();

        if (number <= 0) {

            throw new IllegalArgumentException();
        }

        return number;
    }

    private void ensureUsable() {

        if (closed.get()
                || Thread.currentThread().isInterrupted()) {

            throw new IllegalStateException(
                    "Cancellation polling client unavailable"
            );
        }
    }

    @Override
    public void close() {

        if (closed.compareAndSet(false, true)) {

            client.shutdownNow();
        }
    }

    private static final class BodyTooLargeException
            extends IOException {}

    private static final class LimitedBodySubscriber
            implements HttpResponse.BodySubscriber<byte[]> {

        private final int limit;

        private final ByteArrayOutputStream output =
                new ByteArrayOutputStream();

        private final CompletableFuture<byte[]> result =
                new CompletableFuture<>();

        private Flow.Subscription subscription;

        private LimitedBodySubscriber(int limit) {

            this.limit = limit;
        }

        @Override
        public CompletionStage<byte[]> getBody() {

            return result;
        }

        @Override
        public void onSubscribe(
                Flow.Subscription subscription
        ) {

            if (this.subscription != null) {

                subscription.cancel();

                return;
            }

            this.subscription = subscription;

            subscription.request(1);
        }

        @Override
        public void onNext(
                List<ByteBuffer> buffers
        ) {

            if (result.isDone()) {

                return;
            }

            for (ByteBuffer buffer : buffers) {

                int length = buffer.remaining();

                if (length > limit - output.size()) {

                    subscription.cancel();

                    result.completeExceptionally(
                            new BodyTooLargeException()
                    );

                    return;
                }

                byte[] bytes = new byte[length];

                buffer.get(bytes);

                output.writeBytes(bytes);
            }

            subscription.request(1);
        }

        @Override
        public void onError(Throwable throwable) {

            result.completeExceptionally(throwable);
        }

        @Override
        public void onComplete() {

            result.complete(output.toByteArray());
        }
    }
}
