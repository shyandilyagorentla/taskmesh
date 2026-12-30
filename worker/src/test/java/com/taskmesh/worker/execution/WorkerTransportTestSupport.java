package com.taskmesh.worker.execution;

import java.io.IOException;

import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import java.nio.ByteBuffer;

import java.util.ArrayList;
import java.util.List;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import java.util.function.Supplier;

import org.mockito.ArgumentMatchers;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

final class WorkerTransportTestSupport {

    enum Scenario {

        TIMEOUT,

        TRANSPORT_FAILURE,

        PARTIAL_RESPONSE_FAILURE,

        OVERSIZED_THEN_ERROR,

        OVERSIZED_THEN_COMPLETE,

        INTERRUPTED;

        boolean oversized() {

            return this == OVERSIZED_THEN_ERROR
                    || this == OVERSIZED_THEN_COMPLETE;
        }

        boolean interrupted() {

            return this == INTERRUPTED;
        }
    }

    private final Scenario scenario;

    private final HttpClient transport =
            mock(HttpClient.class);

    private final List<HttpRequest> requests =
            new ArrayList<>();

    private final List<CompletableFuture<?>> futures =
            new ArrayList<>();

    WorkerTransportTestSupport(Scenario scenario) {

        this.scenario = scenario;

        doAnswer(invocation -> {

            HttpRequest request =
                    invocation.getArgument(0);

            HttpResponse.BodyHandler<byte[]> handler =
                    invocation.getArgument(1);

            requests.add(request);

            CompletableFuture<HttpResponse<byte[]>> future =
                    createResponse(handler);

            futures.add(future);

            return future;

        }).when(transport).sendAsync(
                any(HttpRequest.class),

                ArgumentMatchers
                        .<HttpResponse.BodyHandler<byte[]>>any()
        );
    }

    <T> T createClient(Supplier<T> constructor) {

        var builder = mock(
                HttpClient.Builder.class,
                RETURNS_SELF
        );

        when(builder.build()).thenReturn(transport);

        try (var factory = mockStatic(HttpClient.class)) {

            factory.when(HttpClient::newBuilder)
                    .thenReturn(builder);

            T client = constructor.get();

            factory.verify(
                    HttpClient::newBuilder,
                    times(1)
            );

            return client;
        }
    }

    private CompletableFuture<HttpResponse<byte[]>>
    createResponse(
            HttpResponse.BodyHandler<byte[]> handler
    ) {

        return switch (scenario) {

            case TIMEOUT -> new TimeoutFuture();

            case INTERRUPTED -> new InterruptedFuture();

            case TRANSPORT_FAILURE ->
                    CompletableFuture.failedFuture(
                            new IOException(
                                    "Controlled transport failure",
                                    new IOException(
                                            "Controlled connection failure"
                                    )
                            )
                    );

            case PARTIAL_RESPONSE_FAILURE,
                 OVERSIZED_THEN_ERROR,
                 OVERSIZED_THEN_COMPLETE ->
                    deliverBody(handler);
        };
    }

    private CompletableFuture<HttpResponse<byte[]>>
    deliverBody(
            HttpResponse.BodyHandler<byte[]> handler
    ) {

        var info = mock(
                HttpResponse.ResponseInfo.class
        );

        when(info.statusCode()).thenReturn(200);

        var subscriber = handler.apply(info);

        var subscription = mock(
                Flow.Subscription.class
        );

        subscriber.onSubscribe(subscription);

        subscriber.onNext(
                List.of(
                        ByteBuffer.wrap(
                                new byte[]{1, 2, 3}
                        )
                )
        );

        if (scenario == Scenario.PARTIAL_RESPONSE_FAILURE) {

            subscriber.onError(
                    new IOException(
                            "Controlled incomplete response"
                    )
            );

        } else {

            // Exceeds each supported response-size limit.
            subscriber.onNext(
                    List.of(
                            ByteBuffer.allocate(
                                    2 * 1024 * 1024 + 1
                            )
                    )
            );

            verify(subscription, times(1)).cancel();

            // Model a response signal already in flight
            // when subscription cancellation occurred.
            subscriber.onNext(
                    List.of(
                            ByteBuffer.wrap(new byte[]{4})
                    )
            );

            if (scenario == Scenario.OVERSIZED_THEN_ERROR) {

                subscriber.onError(
                        new IOException(
                                "Controlled late transport failure"
                        )
                );

            } else {

                subscriber.onComplete();
            }
        }

        var body = subscriber.getBody()
                .toCompletableFuture();

        assertTrue(
                body.isCompletedExceptionally(),
                "Invalid response must fail"
        );

        return body.thenApply(bytes -> {

            throw new AssertionError(
                    "Rejected body became a successful response"
            );
        });
    }

    void verifyRequests(int expected) {

        assertEquals(expected, requests.size());

        assertEquals(expected, futures.size());

        verify(transport, times(expected))
                .sendAsync(
                        any(HttpRequest.class),
                        ArgumentMatchers
                                .<HttpResponse.BodyHandler<byte[]>>any()
                );

        // Retry attempts must reuse the original request.
        for (HttpRequest request : requests) {

            assertSame(
                    requests.getFirst(),
                    request
            );
        }

        if (scenario == Scenario.TIMEOUT
                || scenario == Scenario.INTERRUPTED) {

            assertTrue(
                    futures.stream().allMatch(
                            CompletableFuture::isCancelled
                    ),
                    "Abandoned requests must be cancelled"
            );
        }
    }

    private static final class TimeoutFuture
            extends CompletableFuture<HttpResponse<byte[]>> {

        @Override
        public HttpResponse<byte[]> get(
                long timeout,
                TimeUnit unit
        ) throws TimeoutException {

            throw new TimeoutException(
                    "Controlled future timeout"
            );
        }
    }

    private static final class InterruptedFuture
            extends CompletableFuture<HttpResponse<byte[]>> {

        @Override
        public HttpResponse<byte[]> get(
                long timeout,
                TimeUnit unit
        ) throws InterruptedException {

            throw new InterruptedException(
                    "Controlled interrupted request"
            );
        }
    }
}
