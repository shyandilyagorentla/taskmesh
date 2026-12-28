package com.taskmesh.worker.execution;

import com.taskmesh.common.execution.WorkerExecutionLogReceipt;
import com.taskmesh.common.execution.WorkerExecutionLogReceiptCodec;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import java.nio.ByteBuffer;

import java.time.Duration;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Single-attempt transport for best-effort diagnostics.
 *
 * Retry scheduling belongs to the retry processor,
 * not to the execution handler or this HTTP client.
 */
public final class WorkerExecutionLogHttpClient
        implements AutoCloseable {

    private static final int MAX_RESPONSE_BYTES =
            WorkerExecutionLogReceiptCodec.MAX_ACK_BYTES;

    public enum Delivery {

        ACKNOWLEDGED,

        RETRY,

        REJECTED
    }

    private final URI endpoint;

    private final String workerId;

    private final UUID instanceId;

    private final String secret;

    private final Duration timeout;

    private final HttpClient client;

    private final WorkerExecutionLogReceiptCodec codec =
            new WorkerExecutionLogReceiptCodec();

    private final AtomicBoolean closed =
            new AtomicBoolean();

    public WorkerExecutionLogHttpClient(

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
                Duration.ofSeconds(3)
        );
    }

    WorkerExecutionLogHttpClient(

            URI backendUri,

            String workerId,

            UUID instanceId,

            String secret,

            Duration timeout

    ) {

        this.endpoint = endpoint(backendUri);

        if (workerId == null

                || !workerId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )

                || instanceId == null

                || instanceId.equals(new UUID(0L, 0L))

                || secret == null

                || !secret.matches("[a-f0-9]{64}")

                || timeout == null

                || timeout.isNegative()

                || timeout.isZero()

                || timeout.compareTo(
                        Duration.ofSeconds(10)
                ) > 0) {

            throw new IllegalArgumentException(
                    "Invalid worker log transport configuration"
            );
        }

        this.workerId = workerId;
        this.instanceId = instanceId;
        this.secret = secret;
        this.timeout = timeout;

        this.client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .followRedirects(HttpClient.Redirect.NEVER)
                .version(HttpClient.Version.HTTP_1_1)
                .build();
    }

    public Delivery deliver(
            WorkerExecutionLogReceipt receipt
    ) {

        if (receipt == null

                || !workerId.equals(receipt.workerId())

                || !instanceId.equals(
                        receipt.workerInstanceId()
                )) {

            return Delivery.REJECTED;
        }

        if (closed.get()
                || Thread.currentThread().isInterrupted()) {

            return Delivery.RETRY;
        }

        var request = HttpRequest.newBuilder(endpoint)

                .timeout(timeout)

                .header("Content-Type", "application/json")

                .header("Accept", "application/json")

                .header("X-TaskMesh-Worker-Id", workerId)

                .header("X-TaskMesh-Worker-Secret", secret)

                .POST(
                        HttpRequest.BodyPublishers.ofByteArray(
                                codec.encode(receipt)
                        )
                )

                .build();

        var future = client.sendAsync(

                request,

                info -> info.statusCode() == 200

                        ? new BoundedBodySubscriber()

                        : HttpResponse.BodySubscribers
                                .replacing(new byte[0])
        );

        try {

            /*
             * Bound the complete exchange, including
             * a slowly delivered acknowledgment body.
             */
            var response = future.get(
                    timeout.toNanos(),
                    TimeUnit.NANOSECONDS
            );

            if (response.statusCode() == 200) {

                var contentTypes = response.headers()
                        .allValues("Content-Type");

                if (contentTypes.size() != 1

                        || !contentTypes.getFirst()
                                .split(";", 2)[0]
                                .trim()
                                .equalsIgnoreCase(
                                        "application/json"
                                )

                        || response.headers()
                                .firstValue("Content-Encoding")
                                .isPresent()) {

                    return Delivery.RETRY;
                }

                codec.decodeAcknowledgment(
                        response.body(),
                        receipt.batchId()
                );

                return Delivery.ACKNOWLEDGED;
            }

            int status = response.statusCode();

            if (status == 408

                    || status == 429

                    || status >= 500 && status <= 599) {

                return Delivery.RETRY;
            }

            return Delivery.REJECTED;

        } catch (InterruptedException exception) {

            future.cancel(true);

            Thread.currentThread().interrupt();

            return Delivery.RETRY;

        } catch (
                TimeoutException
                | ExecutionException
                | RuntimeException exception
        ) {

            future.cancel(true);

            return Delivery.RETRY;
        }
    }

    private static URI endpoint(URI base) {

        Objects.requireNonNull(base);

        String host = base.getHost();

        if (host == null

                || base.getUserInfo() != null

                || base.getQuery() != null

                || base.getFragment() != null

                || base.getPath() != null
                    && !base.getPath().isEmpty()
                    && !base.getPath().equals("/")) {

            throw new IllegalArgumentException(
                    "Invalid worker log backend URI"
            );
        }

        boolean loopback =

                "localhost".equalsIgnoreCase(host)

                || "127.0.0.1".equals(host)

                || "[::1]".equals(host)

                || "::1".equals(host);

        if (!"https".equalsIgnoreCase(base.getScheme())

                && !(
                        "http".equalsIgnoreCase(base.getScheme())
                        && loopback
                )) {

            throw new IllegalArgumentException(
                    "Remote worker log delivery requires HTTPS"
            );
        }

        return base.resolve(
                WorkerExecutionLogReceipt.PATH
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
