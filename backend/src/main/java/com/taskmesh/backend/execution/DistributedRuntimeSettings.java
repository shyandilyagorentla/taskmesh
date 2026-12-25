package com.taskmesh.backend.execution;

/**
 * Validated operational limits for automatic distributed
 * execution coordination.
 */
public record DistributedRuntimeSettings(

        int batchSize,

        int workerSearchLimit,

        int maxPagesPerTick,

        long fixedDelayMs,

        long initialDelayMs

) {

    public static final int MAX_BATCH_SIZE = 100;

    public static final int MAX_WORKER_SEARCH_LIMIT = 100;

    public static final int MAX_PAGES_PER_TICK = 20;

    public DistributedRuntimeSettings {

        validateRange(
                "Runtime batch size",
                batchSize,
                1,
                MAX_BATCH_SIZE
        );

        validateRange(
                "Runtime worker search limit",
                workerSearchLimit,
                1,
                MAX_WORKER_SEARCH_LIMIT
        );

        validateRange(
                "Runtime pages per tick",
                maxPagesPerTick,
                1,
                MAX_PAGES_PER_TICK
        );

        validateRange(
                "Runtime fixed delay",
                fixedDelayMs,
                100,
                60000
        );

        validateRange(
                "Runtime initial delay",
                initialDelayMs,
                0,
                300000
        );
    }

    private static void validateRange(

            String name,

            long value,

            long minimum,

            long maximum

    ) {

        if (value < minimum || value > maximum) {

            throw new IllegalArgumentException(

                    name + " must be between "

                            + minimum

                            + " and "

                            + maximum
            );
        }
    }
}
