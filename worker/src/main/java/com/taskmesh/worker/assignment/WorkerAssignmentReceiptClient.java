package com.taskmesh.worker.assignment;

import com.taskmesh.common.event.EventJsonCodec;
import com.taskmesh.common.event.ExecutionAssignmentEvent;
import com.taskmesh.common.event.KafkaTopic;

import com.taskmesh.worker.assignment
        .WorkerAssignmentReceiver.Delivery;

import com.taskmesh.worker.assignment
        .WorkerAssignmentReceiver.Disposition;

import com.taskmesh.worker.assignment
        .WorkerAssignmentReceiver.DurableHandler;

import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import java.time.Duration;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public final class WorkerAssignmentReceiptClient
        implements DurableHandler, AutoCloseable {

    private static final String RECEIPT_PATH =
            "/api/internal/workers/assignments/receipt";

    private static final long[] RETRY_DELAYS =
            new long[] {250L, 500L, 1000L};

    private static final int MAX_RESPONSE_BYTES = 8192;

    private static final Set<String> RESPONSE_FIELDS =
            Set.of(
                    "eventId",
                    "workerId",
                    "workerInstanceId",
                    "disposition"
            );

    private final URI endpoint;

    private final String workerId;

    private final UUID instanceId;

    private final String secret;

    private final Sleeper sleeper;

    private final HttpClient httpClient;

    private final EventJsonCodec codec =
            new EventJsonCodec();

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

    @FunctionalInterface
    interface Sleeper {

        void sleep(long millis)
                throws InterruptedException;
    }

    public static final class ReceiptException
            extends RuntimeException {

        public ReceiptException(String message) {
            super(message);
        }
    }

    public WorkerAssignmentReceiptClient(
            URI backendUrl,
            String workerId,
            UUID instanceId,
            String secret
    ) {

        this(
                backendUrl,
                workerId,
                instanceId,
                secret,
                Thread::sleep
        );
    }

    WorkerAssignmentReceiptClient(
            URI backendUrl,
            String workerId,
            UUID instanceId,
            String secret,
            Sleeper sleeper
    ) {

        this.endpoint = validateOrigin(
                backendUrl
        ).resolve(RECEIPT_PATH);

        this.workerId =
                new WorkerAssignmentConsumerIdentity(
                        workerId
                ).workerId();

        this.instanceId =
                Objects.requireNonNull(instanceId);

        if (instanceId.equals(new UUID(0L, 0L))) {

            throw new IllegalArgumentException(
                    "Invalid worker instance identity"
            );
        }

        if (secret == null
                || !secret.matches("[a-f0-9]{64}")) {

            throw new IllegalArgumentException(
                    "Invalid worker receipt credential"
            );
        }

        this.secret = secret;

        this.sleeper =
                Objects.requireNonNull(sleeper);

        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .followRedirects(
                        HttpClient.Redirect.NEVER
                )
                .build();
    }

    @Override
    public Disposition handle(Delivery delivery) {

        validateDelivery(delivery);

        final String requestBody;

        try {

            requestBody = mapper.writeValueAsString(
                    Map.of(
                            "topic",
                            delivery.topic(),

                            "partitionKey",
                            delivery.partitionKey(),

                            "partition",
                            delivery.partition(),

                            "offset",
                            delivery.offset(),

                            "eventJson",
                            codec.encode(delivery.event())
                    )
            );

        } catch (RuntimeException exception) {

            throw new ReceiptException(
                    "Cannot encode assignment receipt"
            );
        }

        // Build the request once so every retry
        // preserves the original delivery identity.
        HttpRequest request = HttpRequest.newBuilder(
                        endpoint
                )
                .timeout(Duration.ofSeconds(5))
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
                        workerId
                )
                .header(
                        "X-TaskMesh-Worker-Secret",
                        secret
                )
                .POST(
                        HttpRequest.BodyPublishers
                                .ofString(requestBody)
                )
                .build();

        for (int attempt = 0; ; attempt++) {

            checkInterrupted();

            var pending = httpClient.sendAsync(
                    request,
                    ignored -> new LimitedBodySubscriber()
            );

            final HttpResponse<byte[]> response;

            try {

                response = pending.get(
                        5,
                        TimeUnit.SECONDS
                );

            } catch (InterruptedException exception) {

                pending.cancel(true);

                Thread.currentThread().interrupt();

                throw new ReceiptException(
                        "Assignment receipt interrupted"
                );

            } catch (TimeoutException exception) {

                pending.cancel(true);

                retryOrThrow(
                        attempt,
                        "Assignment receipt timed out"
                );

                continue;

            } catch (ExecutionException exception) {

                if (exception.getCause()
                        instanceof IOException) {

                    retryOrThrow(
                            attempt,
                            "Assignment receipt connection failed"
                    );

                    continue;
                }

                throw new ReceiptException(
                        "Assignment receipt response failed"
                );
            }

            int status = response.statusCode();

            if (status == 200) {

                return decodeResponse(
                        delivery,
                        response.body()
                );
            }

            if (retryableStatus(status)) {

                retryOrThrow(
                        attempt,
                        "Assignment receipt failed: HTTP "
                                + status
                );

                continue;
            }

            throw new ReceiptException(
                    "Assignment receipt rejected: HTTP "
                            + status
            );
        }
    }

    private void validateDelivery(
            Delivery delivery
    ) {

        Objects.requireNonNull(delivery);

        var assignment =
                ExecutionAssignmentEvent.fromEnvelope(
                        delivery.event()
                );

        if (!assignment.equals(
                delivery.assignment()
        )) {

            throw new IllegalArgumentException(
                    "Assignment delivery payload mismatch"
            );
        }

        if (!assignment.targets(
                workerId,
                instanceId
        )) {

            throw new IllegalArgumentException(
                    "Assignment targets another worker instance"
            );
        }

        if (!KafkaTopic.ASSIGNMENTS.topicName()
                .equals(delivery.topic())

                || !assignment.executionId().toString()
                .equals(delivery.partitionKey())

                || delivery.partition() < 0

                || delivery.offset() < 0) {

            throw new IllegalArgumentException(
                    "Invalid assignment delivery metadata"
            );
        }
    }

    private Disposition decodeResponse(
            Delivery delivery,
            byte[] body
    ) {

        if (body == null
                || body.length == 0
                || body.length > MAX_RESPONSE_BYTES) {

            throw new ReceiptException(
                    "Invalid assignment receipt response size"
            );
        }

        final Map<?, ?> response;

        try {

            response = mapper.readValue(
                    body,
                    Map.class
            );

        } catch (RuntimeException exception) {

            throw new ReceiptException(
                    "Invalid assignment receipt response"
            );
        }

        if (response == null
                || !response.keySet().equals(
                        RESPONSE_FIELDS
                )) {

            throw new ReceiptException(
                    "Invalid assignment receipt response fields"
            );
        }

        if (!delivery.event().eventId().toString()
                .equals(response.get("eventId"))

                || !workerId.equals(
                        response.get("workerId")
                )

                || !instanceId.toString().equals(
                        response.get("workerInstanceId")
                )) {

            throw new ReceiptException(
                    "Assignment receipt response identity mismatch"
            );
        }

        if (!(response.get("disposition")
                instanceof String disposition)) {

            throw new ReceiptException(
                    "Invalid assignment receipt disposition"
            );
        }

        try {

            return Disposition.valueOf(disposition);

        } catch (IllegalArgumentException exception) {

            throw new ReceiptException(
                    "Unknown assignment receipt disposition"
            );
        }
    }

    private static URI validateOrigin(URI uri) {

        Objects.requireNonNull(uri);

        if (uri.getHost() == null
                || uri.getUserInfo() != null
                || uri.getQuery() != null
                || uri.getFragment() != null

                || !(
                        "".equals(uri.getRawPath())
                        || "/".equals(uri.getRawPath())
                )

                || uri.getPort() == 0
                || uri.getPort() > 65535) {

            throw new IllegalArgumentException(
                    "Invalid assignment backend origin"
            );
        }

        if ("https".equalsIgnoreCase(uri.getScheme())) {
            return uri;
        }

        String host = uri.getHost();

        boolean loopback =
                "localhost".equalsIgnoreCase(host)
                || "127.0.0.1".equals(host)
                || "[::1]".equals(host)
                || "::1".equals(host);

        if ("http".equalsIgnoreCase(uri.getScheme())
                && loopback) {

            return uri;
        }

        throw new IllegalArgumentException(
                "Assignment backend requires HTTPS or local HTTP"
        );
    }

    private static boolean retryableStatus(
            int status
    ) {

        return switch (status) {

            case 408, 429, 500,
                 502, 503, 504 -> true;

            default -> false;
        };
    }

    private void retryOrThrow(
            int attempt,
            String message
    ) {

        if (attempt >= RETRY_DELAYS.length) {

            throw new ReceiptException(message);
        }

        try {

            sleeper.sleep(
                    RETRY_DELAYS[attempt]
            );

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new ReceiptException(
                    "Assignment receipt retry interrupted"
            );
        }
    }

    private static void checkInterrupted() {

        if (Thread.currentThread().isInterrupted()) {

            throw new ReceiptException(
                    "Assignment receipt interrupted"
            );
        }
    }

    @Override
    public void close() {

        httpClient.shutdownNow();
    }

    private static final class LimitedBodySubscriber
            implements HttpResponse.BodySubscriber<byte[]> {

        private final HttpResponse.BodySubscriber<byte[]>
                delegate =
                HttpResponse.BodySubscribers.ofByteArray();

        private Flow.Subscription subscription;

        private int receivedBytes;

        private boolean terminated;

        @Override
        public CompletionStage<byte[]> getBody() {

            return delegate.getBody();
        }

        @Override
        public void onSubscribe(
                Flow.Subscription subscription
        ) {

            this.subscription = subscription;

            delegate.onSubscribe(subscription);
        }

        @Override
        public void onNext(
                List<ByteBuffer> buffers
        ) {

            if (terminated) {
                return;
            }

            for (ByteBuffer buffer : buffers) {

                if (buffer.remaining()
                        > MAX_RESPONSE_BYTES
                            - receivedBytes) {

                    terminated = true;

                    subscription.cancel();

                    delegate.onError(
                            new ReceiptException(
                                    "Assignment receipt response too large"
                            )
                    );

                    return;
                }

                receivedBytes += buffer.remaining();
            }

            delegate.onNext(buffers);
        }

        @Override
        public void onError(Throwable error) {

            if (!terminated) {

                terminated = true;
                delegate.onError(error);
            }
        }

        @Override
        public void onComplete() {

            if (!terminated) {

                terminated = true;
                delegate.onComplete();
            }
        }
    }
}
