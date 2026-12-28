package com.taskmesh.worker.execution;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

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

public final class WorkerHeartbeatHttpClient
        implements AutoCloseable {

    private static final int MAX_BODY_BYTES = 4096;

    private static final int MAX_ATTEMPTS = 2;

    private static final Set<Integer> RETRYABLE_STATUSES =
            Set.of(408, 429, 500, 502, 503, 504);

    private static final Set<String> ACK_FIELDS = Set.of(
            "workerId",
            "workerInstanceId",
            "heartbeatSequence",
            "disposition"
    );

    public enum Disposition {

        ACCEPTED,

        DUPLICATE,

        DRAIN_REQUIRED
    }

    public enum FailureReason {

        CLOSED,

        INVALID_SNAPSHOT,

        HTTP_REJECTED,

        DRAIN_REQUIRED,

        INVALID_ACKNOWLEDGEMENT,

        RETRIES_EXHAUSTED,

        INTERRUPTED
    }

    public static final class HeartbeatException
            extends RuntimeException {

        private final FailureReason reason;

        private final int httpStatus;

        public HeartbeatException(
                FailureReason reason,
                int httpStatus
        ) {

            super(reason.name() + " (HTTP " + httpStatus + ")");

            this.reason = reason;

            this.httpStatus = httpStatus;
        }

        public FailureReason reason() {

            return reason;
        }

        public int httpStatus() {

            return httpStatus;
        }
    }

    private final URI endpoint;

    private final String workerId;

    private final UUID instanceId;

    private final String secret;

    private final Duration requestTimeout;

    private final Duration retryDelay;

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

    public WorkerHeartbeatHttpClient(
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
                Duration.ofSeconds(2),
                Duration.ofMillis(250)
        );
    }

    WorkerHeartbeatHttpClient(
            URI backendUrl,
            String workerId,
            UUID instanceId,
            String secret,
            Duration requestTimeout,
            Duration retryDelay
    ) {

        this.endpoint = validateEndpoint(backendUrl);

        // Validate identity using the shared contract.
        new WorkerPresenceSnapshot(
                workerId,
                instanceId,
                1L,
                1,
                0,
                1,
                0,
                false
        );

        if (secret == null
                || !secret.matches("[a-f0-9]{64}")) {

            throw new IllegalArgumentException(
                    "Invalid worker credential"
            );
        }

        Objects.requireNonNull(requestTimeout);

        Objects.requireNonNull(retryDelay);

        if (requestTimeout.isNegative()
                || requestTimeout.isZero()
                || requestTimeout.compareTo(
                        Duration.ofSeconds(10)
                ) > 0) {

            throw new IllegalArgumentException(
                    "Invalid heartbeat request timeout"
            );
        }

        if (retryDelay.isNegative()
                || retryDelay.compareTo(
                        Duration.ofSeconds(2)
                ) > 0) {

            throw new IllegalArgumentException(
                    "Invalid heartbeat retry delay"
            );
        }

        this.workerId = workerId;

        this.instanceId = instanceId;

        this.secret = secret;

        this.requestTimeout = requestTimeout;

        this.retryDelay = retryDelay;

        this.client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .followRedirects(HttpClient.Redirect.NEVER)
                .version(HttpClient.Version.HTTP_1_1)
                .build();
    }

    private static URI validateEndpoint(URI base) {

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
                    "Invalid heartbeat backend URL"
            );
        }

        return base.resolve(
                "/api/internal/workers/heartbeat"
        );
    }

    public Disposition publish(
            WorkerPresenceSnapshot snapshot
    ) {

        ensureUsable();

        if (snapshot == null
                || !snapshot.targets(
                        workerId,
                        instanceId
                )) {

            throw failure(
                    FailureReason.INVALID_SNAPSHOT,
                    0
            );
        }

        // Serialize once. Every retry sends exactly
        // the same heartbeat sequence and payload.
        byte[] body = mapper.writeValueAsBytes(
                Map.of(
                        "heartbeatVersion", 1,
                        "workerId", snapshot.workerId(),
                        "workerInstanceId",
                                snapshot.workerInstanceId()
                                        .toString(),
                        "heartbeatSequence",
                                snapshot.heartbeatSequence(),
                        "maxConcurrentJobs",
                                snapshot.maxConcurrentJobs(),
                        "occupiedExecutionSlots",
                                snapshot.occupiedExecutionSlots(),
                        "pendingResultCapacity",
                                snapshot.pendingResultCapacity(),
                        "occupiedPendingResultSlots",
                                snapshot.occupiedPendingResultSlots(),
                        "acceptingWork",
                                snapshot.acceptingWork()
                )
        );

        if (body.length > MAX_BODY_BYTES) {

            throw failure(
                    FailureReason.INVALID_SNAPSHOT,
                    0
            );
        }

        HttpRequest request = HttpRequest.newBuilder(
                        endpoint
                )
                .timeout(requestTimeout)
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
                                .ofByteArray(body)
                )
                .build();

        int lastStatus = 0;

        for (int attempt = 1;
             attempt <= MAX_ATTEMPTS;
             attempt++) {

            ensureUsable();

            try {

                var response = send(request);

                lastStatus = response.statusCode();

                if (lastStatus == 200) {

                    return validateAcknowledgement(
                            response,
                            snapshot
                    );
                }

                if (lastStatus == 409) {

                    var notification =
                            validateAcknowledgement(
                                    response,
                                    snapshot
                            );

                    if (notification
                            != Disposition.DRAIN_REQUIRED) {

                        throw failure(
                                FailureReason.HTTP_REJECTED,
                                lastStatus
                        );
                    }

                    /*
                     * Do not count this notification
                     * as a successful heartbeat.
                     *
                     * The runtime will handle this
                     * typed control signal.
                     */

                    throw failure(
                            FailureReason.DRAIN_REQUIRED,
                            lastStatus
                    );
                }

                if (!RETRYABLE_STATUSES.contains(
                        lastStatus
                )) {

                    throw failure(
                            FailureReason.HTTP_REJECTED,
                            lastStatus
                    );
                }

            } catch (IOException exception) {

                lastStatus = 0;
            }

            if (attempt < MAX_ATTEMPTS) {

                waitBeforeRetry();
            }
        }

        throw failure(
                FailureReason.RETRIES_EXHAUSTED,
                lastStatus
        );
    }

    private HttpResponse<byte[]> send(
            HttpRequest request
    ) throws IOException {

        CompletableFuture<HttpResponse<byte[]>> future;

        try {

            future = client.sendAsync(
                    request,
                    responseInfo ->
                            new LimitedBodySubscriber(
                                    MAX_BODY_BYTES
                            )
            );

        } catch (IllegalStateException exception) {

            if (closed.get()) {

                throw failure(
                        FailureReason.CLOSED,
                        0
                );
            }

            throw exception;
        }

        try {

            return future.get(
                    requestTimeout.toNanos(),
                    TimeUnit.NANOSECONDS
            );

        } catch (InterruptedException exception) {

            future.cancel(true);

            Thread.currentThread().interrupt();

            throw failure(
                    FailureReason.INTERRUPTED,
                    0
            );

        } catch (TimeoutException exception) {

            future.cancel(true);

            throw new IOException(
                    "Heartbeat request timed out"
            );

        } catch (ExecutionException exception) {

            if (closed.get()) {

                throw failure(
                        FailureReason.CLOSED,
                        0
                );
            }

            Throwable cause = exception.getCause();

            while (cause != null) {

                if (cause instanceof BodyTooLargeException) {

                    throw failure(
                            FailureReason.INVALID_ACKNOWLEDGEMENT,
                            0
                    );
                }

                cause = cause.getCause();
            }

            throw new IOException(
                    "Heartbeat transport failed"
            );
        }
    }

    private Disposition validateAcknowledgement(
            HttpResponse<byte[]> response,
            WorkerPresenceSnapshot snapshot
    ) {

        try {

            var contentTypes = response.headers()
                    .allValues("Content-Type");

            if (contentTypes.size() != 1
                    || !contentTypes.getFirst()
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
                    || !fields.keySet().equals(
                            ACK_FIELDS
                    )) {

                throw new IllegalArgumentException();
            }

            if (!workerId.equals(
                    fields.get("workerId")
            )) {

                throw new IllegalArgumentException();
            }

            if (!instanceId.toString().equals(
                    fields.get("workerInstanceId")
            )) {

                throw new IllegalArgumentException();
            }

            Object sequence =
                    fields.get("heartbeatSequence");

            if (!(sequence instanceof Integer)
                    && !(sequence instanceof Long)) {

                throw new IllegalArgumentException();
            }

            if (((Number) sequence).longValue()
                    != snapshot.heartbeatSequence()) {

                throw new IllegalArgumentException();
            }

            Object disposition =
                    fields.get("disposition");

            if (response.statusCode() == 409) {

                if ("DRAIN_REQUIRED".equals(disposition)
                        && snapshot.acceptingWork()) {

                    return Disposition.DRAIN_REQUIRED;
                }

                throw new IllegalArgumentException();
            }

            if (response.statusCode() != 200) {

                throw new IllegalArgumentException();
            }

            if ("ACCEPTED".equals(disposition)) {

                return Disposition.ACCEPTED;
            }

            if ("DUPLICATE".equals(disposition)) {

                return Disposition.DUPLICATE;
            }

            throw new IllegalArgumentException();

        } catch (IOException | RuntimeException exception) {

            throw failure(
                    response.statusCode() == 409
                            ? FailureReason.HTTP_REJECTED
                            : FailureReason.INVALID_ACKNOWLEDGEMENT,

                    response.statusCode()
            );
        }
    }

    private void ensureUsable() {

        if (closed.get()) {

            throw failure(
                    FailureReason.CLOSED,
                    0
            );
        }

        if (Thread.currentThread().isInterrupted()) {

            throw failure(
                    FailureReason.INTERRUPTED,
                    0
            );
        }
    }

    private void waitBeforeRetry() {

        ensureUsable();

        try {

            Thread.sleep(retryDelay);

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw failure(
                    FailureReason.INTERRUPTED,
                    0
            );
        }
    }

    private static HeartbeatException failure(
            FailureReason reason,
            int status
    ) {

        return new HeartbeatException(
                reason,
                status
        );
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
