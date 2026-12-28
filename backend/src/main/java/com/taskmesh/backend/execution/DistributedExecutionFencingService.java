package com.taskmesh.backend.execution;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.stereotype.Component;

import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;

/**
 * Calculates the next execution ownership fencing token
 * from durable execution attempt history.
 *
 * Fencing tokens are scoped to a single execution.
 *
 * Callers must acquire earlier lifecycle locks before
 * invoking this component:
 *
 * worker -> parent job -> execution.
 *
 * The calculated token must be persisted together with
 * the new execution attempt inside the same transaction.
 *
 * This component does not independently consume or
 * persist a fencing token.
 */
@Component
public class DistributedExecutionFencingService {

    private final JdbcTemplate jdbc;

    private com.taskmesh.backend.observability.RuntimeMetrics runtimeMetrics =
            com.taskmesh.backend.observability.RuntimeMetrics.disabled();

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    void configureRuntimeMetrics(com.taskmesh.backend.observability.RuntimeMetrics metrics) {
        this.runtimeMetrics = metrics;
    }

    public DistributedExecutionFencingService(
            JdbcTemplate jdbc
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /**
     * Calculates the next fencing token while retaining
     * the execution row lock until transaction completion.
     *
     * Historical execution attempts must be retained
     * to preserve monotonic ownership generations.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public long nextToken(
            long executionRowId
    ) {
        return runtimeMetrics.observe(
                com.taskmesh.backend.observability.RuntimeMetrics.Operation.FENCING_CALCULATION,
                () -> calculateNextToken(executionRowId),
                value -> com.taskmesh.backend.observability.RuntimeMetrics.Outcome.SUCCESS);
    }

    private long calculateNextToken(long executionRowId) {

        if (executionRowId <= 0) {

            throw new IllegalArgumentException(
                    "Execution row ID must be positive"
            );
        }

        var executions = jdbc.queryForList(
                """
                SELECT id
                FROM job_executions
                WHERE id = ?
                FOR UPDATE
                """,

                Long.class,

                executionRowId
        );

        if (executions.isEmpty()) {

            throw new IllegalArgumentException(
                    "Execution does not exist"
            );
        }

        if (executions.size() != 1) {

            throw new IllegalStateException(
                    "Multiple execution rows found"
            );
        }

        Long previousToken = jdbc.queryForObject(
                """
                SELECT COALESCE(
                    MAX(fencing_token),
                    0
                )
                FROM execution_attempts
                WHERE execution_id = ?
                """,

                Long.class,

                executionRowId
        );

        if (previousToken == null
                || previousToken < 0) {

            throw new IllegalStateException(
                    "Invalid execution fencing history"
            );
        }

        try {

            return Math.addExact(
                    previousToken,
                    1L
            );

        } catch (ArithmeticException exception) {

            throw new IllegalStateException(
                    "Execution fencing token exhausted",
                    exception
            );
        }
    }
}
