package com.taskmesh.worker.execution;

import com.taskmesh.common.execution.WorkerExecutionResult;
import com.taskmesh.common.execution.WorkerExecutionResultCodec;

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
import java.util.concurrent.atomic.AtomicBoolean;

public final class WorkerResultReportingClient
        implements AutoCloseable {

    private static final int MAX_RESPONSE_BYTES = 8192;

    private static final Set<Integer> RETRYABLE_STATUS =
            Set.of(408, 429, 500, 502, 503, 504);

    private static final Set<String> RESPONSE_FIELDS =
            Set.of(
                    "reportId",
                    "workerId",
                    "workerInstanceId",
                    "disposition"
            );

    public enum Disposition {

        DURABLY_RECEIVED,
        DURABLE_DUPLICATE
    }

    public enum FailureReason {

        CLOSED,
        INVALID_REPORT,
        HTTP_REJECTED,
        INVALID_ACKNOWLEDGEMENT,
        RETRIES_EXHAUSTED,
        INTERRUPTED
    }

    public static final class ReportingException
            extends RuntimeException {

        private final FailureReason reason;

        private final int httpStatus;

        public ReportingException(
                FailureReason reason,
                int httpStatus
        ) {

            super("Worker result reporting failed: " + reason);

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

    private final HttpClient client;

    private final URI endpoint;

    private final String workerId;

    private final UUID instanceId;

    private final String secret;

    private final Duration requestTimeout;

    private final List<Duration> retryDelays;

    private final AtomicBoolean closed =
            new AtomicBoolean();

    private final WorkerExecutionResultCodec codec =
            new WorkerExecutionResultCodec();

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

    public WorkerResultReportingClient(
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
                Duration.ofSeconds(5),
                List.of(
                        Duration.ofMillis(250),
                        Duration.ofMillis(500),
                        Duration.ofSeconds(1)
                )
        );
    }

    WorkerResultReportingClient(
            URI backendUri,
            String workerId,
            UUID instanceId,
            String secret,
            Duration requestTimeout,
            List<Duration> retryDelays
    ) {

        this.endpoint = endpoint(backendUri);

        if (workerId == null
                || !workerId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )) {

            throw new IllegalArgumentException(
                    "Invalid reporting worker ID"
            );
        }

        if (instanceId == null
                || instanceId.equals(new UUID(0L, 0L))) {

            throw new IllegalArgumentException(
                    "Invalid reporting worker instance"
            );
        }

        if (secret == null
                || !secret.matches("[a-f0-9]{64}")) {

            throw new IllegalArgumentException(
                    "Invalid reporting credentials"
            );
        }

        Objects.requireNonNull(requestTimeout);

        if (requestTimeout.isZero()
                || requestTimeout.isNegative()
                || requestTimeout.compareTo(
                        Duration.ofSeconds(30)
                ) > 0) {

            throw new IllegalArgumentException(
                    "Invalid reporting request timeout"
            );
        }

        this.retryDelays = List.copyOf(retryDelays);

        if (this.retryDelays.size() > 3
                || this.retryDelays.stream().anyMatch(
                        delay -> delay.isNegative()
                                || delay.compareTo(
                                        Duration.ofSeconds(10)
                                ) > 0
                )) {

            throw new IllegalArgumentException(
                    "Invalid reporting retry delays"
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

    public Disposition report(
            WorkerExecutionResult report
    ) {

        requireOpen();

        requireNotInterrupted();

        if (report == null
                || !report.belongsTo(
                        workerId,
                        instanceId
                )) {

            throw failure(
                    FailureReason.INVALID_REPORT,
                    0
            );
        }

        byte[] body;

        try {

            body = codec.encode(report);

        } catch (RuntimeException exception) {

            throw failure(
                    FailureReason.INVALID_REPORT,
                    0
            );
        }

        // Serialize once. Every retry uses the same
        // stable report identity and request bytes.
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

        for (int attempt = 0;
             attempt <= retryDelays.size();
             attempt++) {

            requireOpen();

            requireNotInterrupted();

            lastStatus = 0;

            try {

                var response = send(request);

                lastStatus = response.statusCode();

                if (lastStatus == 200) {

                    return validateAcknowledgement(
                            report,
                            response
                    );
                }

                if (!RETRYABLE_STATUS.contains(
                        lastStatus
                )) {

                    throw failure(
                            FailureReason.HTTP_REJECTED,
                            lastStatus
                    );
                }

            } catch (IOException
                     | TimeoutException exception) {

                // Transport failure: retry with the
                // original report identity and body.
            }

            if (attempt < retryDelays.size()) {

                sleep(retryDelays.get(attempt));
            }
        }

        requireOpen();

        requireNotInterrupted();

        throw failure(
                FailureReason.RETRIES_EXHAUSTED,
                lastStatus
        );
    }

    private HttpResponse<byte[]> send(
            HttpRequest request
    ) throws IOException, TimeoutException {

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

            throw exception;

        } catch (ExecutionException exception) {

            Throwable cause = exception.getCause();

            for (
                    Throwable current = cause;
                    current != null;
                    current = current.getCause()
            ) {

                if (current instanceof OversizedResponse) {

                    throw failure(
                            FailureReason.INVALID_ACKNOWLEDGEMENT,
                            200
                    );
                }

                if (current.getCause() == current) {

                    break;
                }
            }

            requireOpen();

            throw new IOException(
                    "Worker result transport failed"
            );
        }
    }

    private Disposition validateAcknowledgement(
            WorkerExecutionResult report,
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

            Map<?, ?> fields = mapper.readValue(
                    json,
                    Map.class
            );

            if (fields == null
                    || !fields.keySet().equals(
                            RESPONSE_FIELDS
                    )) {

                throw new IllegalArgumentException();
            }

            if (!report.reportId().toString().equals(
                    fields.get("reportId")
            )
                    || !workerId.equals(
                            fields.get("workerId")
                    )
                    || !instanceId.toString().equals(
                            fields.get("workerInstanceId")
                    )) {

                throw new IllegalArgumentException();
            }

            if (!(fields.get("disposition")
                    instanceof String disposition)) {

                throw new IllegalArgumentException();
            }

            return Disposition.valueOf(disposition);

        } catch (Exception exception) {

            throw failure(
                    FailureReason.INVALID_ACKNOWLEDGEMENT,
                    200
            );
        }
    }

    private static URI endpoint(URI base) {

        Objects.requireNonNull(base);

        String scheme = base.getScheme();

        String host = base.getHost();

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
                        || "[::1]".equals(host)
                        || "::1".equals(host);

        if (!"https".equalsIgnoreCase(scheme)
                && !(
                        "http".equalsIgnoreCase(scheme)
                        && loopback
                )) {

            throw new IllegalArgumentException(
                    "Remote result reporting requires HTTPS"
            );
        }

        return base.resolve(
                "/api/internal/workers/results/receipt"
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

    private static void requireNotInterrupted() {

        if (Thread.currentThread().isInterrupted()) {

            throw failure(
                    FailureReason.INTERRUPTED,
                    0
            );
        }
    }

    private static void sleep(Duration delay) {

        try {

            Thread.sleep(delay);

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw failure(
                    FailureReason.INTERRUPTED,
                    0
            );
        }
    }

    private static ReportingException failure(
            FailureReason reason,
            int httpStatus
    ) {

        return new ReportingException(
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
