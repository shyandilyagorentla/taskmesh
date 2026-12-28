package com.taskmesh.worker.execution;

import com.taskmesh.common.execution.WorkerExecutionLogReceipt;

import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;

import static com.taskmesh.worker.execution
        .WorkerExecutionLogHttpClient.Delivery;

/**
 * Processes at most one diagnostic batch per tick.
 *
 * Runtime scheduling supplies the delay between ticks.
 * There is no retry loop on the execution handler.
 */
public final class WorkerExecutionLogRetryProcessor {

    public enum TickResult {

        IDLE,

        ACKNOWLEDGED,

        RETAINED,

        DISCARDED
    }

    private final WorkerExecutionLogBuffer buffer;

    private final Function<
            WorkerExecutionLogReceipt,
            Delivery
    > transport;

    private final int maxAttempts;

    private UUID activeBatchId;

    private int attempts;

    public WorkerExecutionLogRetryProcessor(

            WorkerExecutionLogBuffer buffer,

            Function<
                    WorkerExecutionLogReceipt,
                    Delivery
            > transport,

            int maxAttempts

    ) {

        this.buffer = Objects.requireNonNull(buffer);

        this.transport = Objects.requireNonNull(transport);

        if (maxAttempts < 1 || maxAttempts > 64) {

            throw new IllegalArgumentException(
                    "Invalid worker diagnostic retry budget"
            );
        }

        this.maxAttempts = maxAttempts;
    }

    public synchronized TickResult tick() {

        var candidate = buffer.peek();

        if (candidate.isEmpty()) {

            reset();

            return TickResult.IDLE;
        }

        if (Thread.currentThread().isInterrupted()) {

            return TickResult.RETAINED;
        }

        var batch = candidate.orElseThrow();

        if (!batch.batchId().equals(activeBatchId)) {

            activeBatchId = batch.batchId();

            attempts = 0;
        }

        Delivery delivery;

        try {

            delivery = transport.apply(batch.receipt());

            if (delivery == null) {

                delivery = Delivery.RETRY;
            }

        } catch (RuntimeException exception) {

            delivery = Delivery.RETRY;
        }

        if (delivery == Delivery.ACKNOWLEDGED) {

            boolean removed = buffer.acknowledge(
                    batch.batchId()
            );

            reset();

            return removed

                    ? TickResult.ACKNOWLEDGED

                    : TickResult.RETAINED;
        }

        if (Thread.currentThread().isInterrupted()) {

            return TickResult.RETAINED;
        }

        attempts++;

        if (delivery == Delivery.REJECTED

                || attempts >= maxAttempts) {

            boolean removed = buffer.discard(
                    batch.batchId()
            );

            reset();

            return removed

                    ? TickResult.DISCARDED

                    : TickResult.RETAINED;
        }

        return TickResult.RETAINED;
    }

    private void reset() {

        activeBatchId = null;

        attempts = 0;
    }
}
