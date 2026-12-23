package com.taskmesh.common.execution;



import java.util.Objects;
import java.util.Optional;

import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public final class BoundedHandlerExecutor
        implements AutoCloseable {

    private static final long CHECK_INTERVAL_NANOS =
            TimeUnit.MILLISECONDS.toNanos(25);

    private final JobHandlerRegistry registry;

    private final ThreadPoolExecutor executor;

    private final Semaphore capacity;

    private final int maxConcurrentHandlers;

    private final String capacityUnavailableMessage;

    public BoundedHandlerExecutor(
            JobHandlerRegistry registry,
            int maxConcurrentHandlers
    ) {

        this(
                registry,
                maxConcurrentHandlers,
                "Handler capacity unavailable"
        );
    }

    public BoundedHandlerExecutor(
            JobHandlerRegistry registry,
            int maxConcurrentHandlers,
            String capacityUnavailableMessage
    ) {

        this.capacityUnavailableMessage =
                Objects.requireNonNull(
                        capacityUnavailableMessage
                );

        if (capacityUnavailableMessage.isBlank()
                || capacityUnavailableMessage.length() > 4000) {

            throw new IllegalArgumentException(
                    "Invalid capacity unavailable message"
            );
        }

        this.registry = Objects.requireNonNull(registry);

        if (maxConcurrentHandlers < 1
                || maxConcurrentHandlers > 64) {

            throw new IllegalArgumentException(
                    "Handler concurrency must be between 1 and 64"
            );
        }

        this.maxConcurrentHandlers =
                maxConcurrentHandlers;

        this.capacity = new Semaphore(
                maxConcurrentHandlers,
                true
        );

        this.executor = new ThreadPoolExecutor(
                maxConcurrentHandlers,
                maxConcurrentHandlers,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(
                        maxConcurrentHandlers
                ),
                Thread.ofPlatform()
                        .daemon()
                        .name("taskmesh-handler-", 1)
                        .factory(),
                new ThreadPoolExecutor.AbortPolicy()
        );
    }

    public Optional<Reservation> tryReserve() {

        if (executor.isShutdown()
                || !capacity.tryAcquire()) {

            return Optional.empty();
        }

        if (executor.isShutdown()) {

            capacity.release();

            return Optional.empty();
        }

        return Optional.of(new Reservation());
    }

    public final class Reservation
            implements AutoCloseable {

        private final BoundedHandlerExecutor owner =
                BoundedHandlerExecutor.this;

        private boolean submitted;
        private boolean closed;

        private final CompletableFuture<Void> released =
                new CompletableFuture<>();

        public CompletionStage<Void> released() {

            return released.minimalCompletionStage();
        }

        private void releaseCapacity() {

            capacity.release();

            released.complete(null);
        }

        private Reservation() {
        }

        private synchronized Future<JobHandlerResult> submit(
                Callable<JobHandlerResult> operation
        ) {

            if (closed || submitted) {

                throw new IllegalStateException(
                        "Handler reservation is unavailable"
                );
            }

            ReservedTask task =
                    new ReservedTask(
                            operation,
                            this::releaseCapacity
                    );

            executor.execute(task);

            submitted = true;

            return task;
        }

        @Override
        public synchronized void close() {

            if (!closed) {

                closed = true;

                if (!submitted) {

                    releaseCapacity();
                }
            }
        }
    }

    private final class ReservedTask
            extends FutureTask<JobHandlerResult> {

        private final AtomicBoolean released =
                new AtomicBoolean(false);

        private final Runnable onRelease;

        private ReservedTask(
                Callable<JobHandlerResult> operation,
                Runnable onRelease
        ) {

            super(operation);

            this.onRelease =
                    Objects.requireNonNull(onRelease);
        }

        private void releaseCapacity() {

            if (released.compareAndSet(false, true)) {

                onRelease.run();
            }
        }

        @Override
        public void run() {

            try {

                super.run();

            } finally {

                releaseCapacity();
            }
        }

        private void discard() {

            cancel(false);

            releaseCapacity();
        }
    }

    public HandlerExecutionOutcome run(
            JobExecutionContext context
    ) {

        Objects.requireNonNull(context);

        try {

            context.checkpoint();

        } catch (JobHandlerException exception) {

            return HandlerExecutionOutcome.classify(exception);
        }

        var available = tryReserve();

        if (available.isEmpty()) {

            return HandlerExecutionOutcome.failure(
                    JobHandlerException.Code.TRANSIENT_FAILURE,
                    capacityUnavailableMessage
            );
        }

        try (Reservation reservation = available.orElseThrow()) {

            return runReserved(context, reservation);
        }
    }

    public HandlerExecutionOutcome runReserved(
            JobExecutionContext context,
            Reservation reservation
    ) {

        Objects.requireNonNull(context);
        Objects.requireNonNull(reservation);

        if (reservation.owner != this) {

            throw new IllegalArgumentException(
                    "Reservation belongs to another executor"
            );
        }

        Future<JobHandlerResult> future = null;

        try {

            context.checkpoint();

            future = reservation.submit(
                    () -> HandlerInvocation.execute(
                            registry,
                            context
                    )
            );

            while (true) {

                context.checkpoint();

                long remaining =
                        context.control().remainingNanos();

                long waitNanos = Math.min(
                        remaining,
                        CHECK_INTERVAL_NANOS
                );

                try {

                    JobHandlerResult result = future.get(
                            waitNanos,
                            TimeUnit.NANOSECONDS
                    );

                    context.checkpoint();

                    return HandlerExecutionOutcome.success(
                            result
                    );

                } catch (TimeoutException exception) {

                    // The monitoring interval has elapsed.
                    // Recheck the execution deadline and
                    // cancellation state before continuing.

                } catch (ExecutionException exception) {

                    context.checkpoint();

                    Throwable cause = exception.getCause();

                    if (cause instanceof JobHandlerException error) {

                        return HandlerExecutionOutcome.classify(error);
                    }

                    if (cause instanceof Error fatalError) {

                        throw fatalError;
                    }

                    return HandlerExecutionOutcome.failure(
                            JobHandlerException.Code.PERMANENT_FAILURE,
                            "Unexpected handler failure"
                    );
                }
            }

        } catch (JobHandlerException exception) {

            return HandlerExecutionOutcome.classify(exception);

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            return HandlerExecutionOutcome.failure(
                    JobHandlerException.Code.CANCELLED,
                    "Execution monitoring interrupted"
            );

        } catch (CancellationException exception) {

            return HandlerExecutionOutcome.failure(
                    JobHandlerException.Code.CANCELLED,
                    "Handler execution cancelled"
            );

        } catch (RejectedExecutionException exception) {

            return HandlerExecutionOutcome.failure(
                    JobHandlerException.Code.TRANSIENT_FAILURE,
                    capacityUnavailableMessage
            );

        } finally {

            if (future != null && !future.isDone()) {

                future.cancel(true);
            }
        }
    }

    public int occupiedSlots() {

        return maxConcurrentHandlers
                - capacity.availablePermits();
    }

    public int availableSlots() {

        return executor.isShutdown()
                ? 0
                : capacity.availablePermits();
    }

    public boolean isShutdown() {

        return executor.isShutdown();
    }

    public int maxConcurrentHandlers() {

        return maxConcurrentHandlers;
    }

    @Override
    public void close() {

        for (Runnable task : executor.shutdownNow()) {

            if (task instanceof ReservedTask reservedTask) {

                reservedTask.discard();
            }
        }
    }
}
