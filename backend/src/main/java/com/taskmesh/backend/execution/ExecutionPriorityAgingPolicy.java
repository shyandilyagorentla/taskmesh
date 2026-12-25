package com.taskmesh.backend.execution;

/**
 * Shared effective scheduling priority calculation.
 *
 * Original execution priority remains unchanged.
 *
 * Aging starts when an execution is both available
 * and durably queued.
 *
 * Callers must supply a consistent database reference
 * time for the complete scheduling discovery sweep.
 */
public final class ExecutionPriorityAgingPolicy {

    private ExecutionPriorityAgingPolicy() {}

    public static final int AGING_INTERVAL_SECONDS = 60;

    public static final int PRIORITY_INCREMENT = 10;

    public static final int MAXIMUM_PRIORITY = 40;

    public static final int MAXIMUM_PROMOTIONS = 3;

    /*
     * SQL contract:
     *
     * e.priority_weight
     * e.available_at
     * e.queued_at
     * aging.reference_time
     */

    public static final String ELIGIBLE_SINCE_SQL =
            "GREATEST(e.available_at, e.queued_at)";

    public static final String EFFECTIVE_WEIGHT_SQL = """
            CASE

                WHEN e.queued_at IS NULL
                    THEN e.priority_weight

                ELSE LEAST(

                    %d,

                    e.priority_weight + %d * CAST(

                        LEAST(

                            %d,

                            GREATEST(

                                0,

                                FLOOR(

                                    EXTRACT(

                                        EPOCH FROM (
                                            aging.reference_time
                                            - %s
                                        )

                                    ) / %d
                                )
                            )
                        )

                        AS integer
                    )
                )

            END
            """.formatted(
                    MAXIMUM_PRIORITY,
                    PRIORITY_INCREMENT,
                    MAXIMUM_PROMOTIONS,
                    ELIGIBLE_SINCE_SQL,
                    AGING_INTERVAL_SECONDS
            );
}
