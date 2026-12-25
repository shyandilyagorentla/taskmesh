package com.taskmesh.worker.execution;

import com.taskmesh.common.execution.WorkerExecutionGrant;

import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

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
import java.util.Optional;
import java.util.UUID;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Retrieves newly committed distributed execution grants.
 *
 * Claim requests are not automatically retried because
 * a failed HTTP response may follow successful ownership
 * commitment on the backend.
 */
public final class WorkerExecutionClaimClient
        implements AutoCloseable {

    private static final int MAX_RESPONSE_BYTES =
            2 * 1024 * 1024;

    public enum FailureReason {

        CLOSED,

        HTTP_REJECTED,

        INVALID_GRANT,

        TRANSPORT_FAILURE,

        INTERRUPTED
    }

    public static final class ClaimException
            extends RuntimeException {

        private final FailureReason reason;

        private final int httpStatus;

        public ClaimException(
                FailureReason reason,
                int httpStatus
        ) {

            super("Worker claim failed: " + reason);

            this.reason = Objects.requireNonNull(reason);

            this.httpStatus = httpStatus;
        }

        public FailureReason reason() {

            return reason;
        }

        public int httpStatus() {

            return httpStatus;
        }
    }

    private final HttpClient client;

    private final URI endpoint;

    private final String workerId;

    private final UUID instanceId;

    private final String secret;

    private final Duration requestTimeout;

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

                    .enable(
                            DeserializationFeature
                                    .FAIL_ON_UNKNOWN_PROPERTIES
                    )

                    .build();

    public WorkerExecutionClaimClient(
            URI backendUri,
            String workerId,
            UUID instanceId,
            String secret
    ) {

        this(
                backendUri,
                workerId,
                instanceId,
                secret,
                Duration.ofSeconds(5)
        );
    }

    WorkerExecutionClaimClient(
            URI backendUri,
            String workerId,
            UUID instanceId,
            String secret,
            Duration requestTimeout
    ) {

        this.endpoint = endpoint(backendUri);

        if (workerId == null
                || !workerId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )) {

            throw new IllegalArgumentException(
                    "Invalid claim worker ID"
            );
        }

        if (instanceId == null
                || instanceId.equals(new UUID(0L, 0L))) {

            throw new IllegalArgumentException(
                    "Invalid claim worker instance"
            );
        }

        if (secret == null
                || !secret.matches("[a-f0-9]{64}")) {

            throw new IllegalArgumentException(
                    "Invalid claim credentials"
            );
        }

        Objects.requireNonNull(requestTimeout);

        if (requestTimeout.isZero()
                || requestTimeout.isNegative()
                || requestTimeout.compareTo(
                        Duration.ofSeconds(30)
                ) > 0) {

            throw new IllegalArgumentException(
                    "Invalid claim request timeout"
            );
        }

        this.workerId = workerId;

        this.instanceId = instanceId;

        this.secret = secret;

        this.requestTimeout = requestTimeout;

        this.client = HttpClient.newBuilder()

                .connectTimeout(Duration.ofSeconds(2))

                .followRedirects(
                        HttpClient.Redirect.NEVER
                )

                .version(HttpClient.Version.HTTP_1_1)

                .build();
    }

    public Optional<WorkerExecutionGrant> claimNext() {

        requireOpen();

        if (Thread.currentThread().isInterrupted()) {

            throw failure(
                    FailureReason.INTERRUPTED,
                    0
            );
        }

        byte[] body = mapper.writeValueAsBytes(
                Map.of(
                        "workerInstanceId",
                        instanceId.toString()
                )
        );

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

        var response = send(request);

        if (response.statusCode() == 204) {

            return Optional.empty();
        }

        if (response.statusCode() != 200) {

            throw failure(
                    FailureReason.HTTP_REJECTED,
                    response.statusCode()
            );
        }

        return Optional.of(
                validateGrant(response)
        );
    }

    private HttpResponse<byte[]> send(
            HttpRequest request
    ) {

        var future = client.sendAsync(
                request,

                responseInfo -> {

                    if (responseInfo.statusCode() != 200) {

                        return HttpResponse.BodySubscribers
                                .replacing(new byte[0]);
                    }

                    return new BoundedBodySubscriber();
                }
        );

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

            throw failure(
                    FailureReason.TRANSPORT_FAILURE,
                    0
            );

        } catch (ExecutionException exception) {

            Throwable current = exception.getCause();

            while (current != null) {

                if (current instanceof OversizedResponse) {

                    throw failure(
                            FailureReason.INVALID_GRANT,
                            200
                    );
                }

                if (current.getCause() == current) {

                    break;
                }

                current = current.getCause();
            }

            requireOpen();

            throw failure(
                    FailureReason.TRANSPORT_FAILURE,
                    0
            );
        }
    }

    private WorkerExecutionGrant validateGrant(
            HttpResponse<byte[]> response
    ) {

        try {

            String contentType = response.headers()

                    .firstValue("Content-Type")

                    .orElse("");

            if (!contentType.split(";", 2)[0]

                    .trim()

                    .equalsIgnoreCase("application/json")) {

                throw new IllegalArgumentException();
            }

            String json = StandardCharsets.UTF_8

                    .newDecoder()

                    .decode(
                            ByteBuffer.wrap(response.body())
                    )

                    .toString();

            WorkerExecutionGrant grant =
                    mapper.readValue(
                            json,
                            WorkerExecutionGrant.class
                    );

            if (grant == null
                    || !grant.targets(
                            workerId,
                            instanceId
                    )) {

                throw new IllegalArgumentException();
            }

            return grant;

        } catch (Exception exception) {

            throw failure(
                    FailureReason.INVALID_GRANT,
                    200
            );
        }
    }

    private static URI endpoint(URI base) {

        Objects.requireNonNull(base);

        String host = base.getHost();

        String scheme = base.getScheme();

        if (host == null
                || base.getUserInfo() != null
                || base.getQuery() != null
                || base.getFragment() != null
                || (
                        base.getPath() != null
                        && !base.getPath().isEmpty()
                        && !base.getPath().equals("/")
                )) {

            throw new IllegalArgumentException(
                    "Invalid backend URI"
            );
        }

        boolean loopback =
                "localhost".equalsIgnoreCase(host)
                        || "127.0.0.1".equals(host)
                        || "::1".equals(host)
                        || "[::1]".equals(host);

        if (!"https".equalsIgnoreCase(scheme)
                && !(
                        "http".equalsIgnoreCase(scheme)
                        && loopback
                )) {

            throw new IllegalArgumentException(
                    "Remote worker claims require HTTPS"
            );
        }

        return base.resolve(
                "/api/internal/workers/assignments/claim-next"
        );
    }

    private void requireOpen() {

        if (closed.get()) {

            throw failure(
                    FailureReason.CLOSED,
                    0
            );
        }
    }

    private static ClaimException failure(
            FailureReason reason,
            int httpStatus
    ) {

        return new ClaimException(
                reason,
                httpStatus
        );
    }

    @Override
    public void close() {

        if (closed.compareAndSet(false, true)) {

            client.shutdownNow();
        }
    }

    private static final class OversizedResponse
            extends RuntimeException {
    }

    private static final class BoundedBodySubscriber
            implements HttpResponse.BodySubscriber<byte[]> {

        private final HttpResponse.BodySubscriber<byte[]>
                delegate =
                        HttpResponse.BodySubscribers
                                .ofByteArray();

        private Flow.Subscription subscription;

        private int received;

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
        public void onNext(List<ByteBuffer> items) {

            if (terminated) {

                return;
            }

            long nextSize = received;

            for (ByteBuffer item : items) {

                nextSize += item.remaining();
            }

            if (nextSize > MAX_RESPONSE_BYTES) {

                terminated = true;

                subscription.cancel();

                delegate.onError(
                        new OversizedResponse()
                );

                return;
            }

            received = (int) nextSize;

            delegate.onNext(items);
        }

        @Override
        public void onError(Throwable throwable) {

            if (!terminated) {

                terminated = true;

                delegate.onError(throwable);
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
