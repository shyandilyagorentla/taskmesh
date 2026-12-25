package com.taskmesh.backend.execution;

import java.util.List;
import java.util.Objects;

import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;

/**
 * Bounded keyset sweep over recovery candidates.
 *
 * Continuation is advisory and process-local.
 * Durable state remains authoritative.
 */
public final class DistributedRuntimeRecoverySweep<T> {

    private final DistributedRuntimeBatchProcessor processor;

    private final BiFunction<Integer, Long, List<T>> discovery;

    private final ToLongFunction<T> identity;

    private long afterExecutionRowId;

    public DistributedRuntimeRecoverySweep(

            DistributedRuntimeBatchProcessor processor,

            BiFunction<Integer, Long, List<T>> discovery,

            ToLongFunction<T> identity

    ) {

        this.processor = Objects.requireNonNull(processor);

        this.discovery = Objects.requireNonNull(discovery);

        this.identity = Objects.requireNonNull(identity);
    }

    public synchronized
    DistributedRuntimeBatchProcessor.RunResult<Void> runOnce(

            Predicate<T> operation

    ) {

        Objects.requireNonNull(operation);

        long[] next = {afterExecutionRowId};

        var result = processor.runBatch(

                limit -> {

                    List<T> candidates = List.copyOf(

                            discovery.apply(

                                    limit,

                                    afterExecutionRowId
                            )
                    );

                    if (candidates.size() > limit) {

                        throw new IllegalStateException(
                                "Recovery discovery exceeded batch size"
                        );
                    }

                    long previous = afterExecutionRowId;

                    for (T candidate : candidates) {

                        long current =
                                identity.applyAsLong(candidate);

                        if (current <= previous) {

                            throw new IllegalStateException(
                                    "Recovery discovery cursor did not advance"
                            );
                        }

                        previous = current;
                    }

                    /*
                     * A short or empty page completes the sweep.
                     *
                     * A full page continues on the next cycle,
                     * even when its candidates could not be applied.
                     */

                    next[0] = candidates.size() == limit
                            ? previous
                            : 0L;

                    return candidates;
                },

                operation
        );

        if (result.discoveryFailure().isEmpty()) {

            afterExecutionRowId = next[0];
        }

        return result;
    }

    public synchronized long continuationRowId() {

        return afterExecutionRowId;
    }
}
