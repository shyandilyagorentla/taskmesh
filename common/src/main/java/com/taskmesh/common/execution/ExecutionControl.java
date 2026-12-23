package com.taskmesh.common.execution;

import java.time.Duration;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

public final class ExecutionControl {

    private static final Duration MAX_TIMEOUT =
            Duration.ofDays(1);

    private final LongSupplier nanoClock;

    private final long startedNanos;

    private final long timeoutNanos;

    private final AtomicBoolean cancelled =
            new AtomicBoolean(false);

    public ExecutionControl(Duration timeout) {

        this(timeout, System::nanoTime);
    }

    public ExecutionControl(
            Duration timeout,
            LongSupplier nanoClock
    ) {

        Objects.requireNonNull(timeout);

        if (timeout.isZero()
                || timeout.isNegative()
                || timeout.compareTo(MAX_TIMEOUT) > 0) {

            throw new IllegalArgumentException(
                    "Timeout must be positive and at most one day"
            );
        }

        this.nanoClock =
                Objects.requireNonNull(nanoClock);

        this.timeoutNanos = timeout.toNanos();

        this.startedNanos = nanoClock.getAsLong();
    }

    public void cancel() {

        cancelled.set(true);
    }

    public boolean isCancellationRequested() {

        return cancelled.get()
                || Thread.currentThread().isInterrupted();
    }

    public long remainingNanos() {

        long elapsed =
                nanoClock.getAsLong() - startedNanos;

        if (elapsed <= 0) {

            return timeoutNanos;
        }

        return elapsed >= timeoutNanos
                ? 0L
                : timeoutNanos - elapsed;
    }

    public boolean isTimedOut() {

        return remainingNanos() == 0;
    }

    public void check() {

        if (isCancellationRequested()) {

            throw new JobHandlerException(
                    JobHandlerException.Code.CANCELLED,
                    "Execution cancellation requested"
            );
        }

        if (isTimedOut()) {

            throw new JobHandlerException(
                    JobHandlerException.Code.TIMED_OUT,
                    "Execution deadline exceeded"
            );
        }
    }
}
