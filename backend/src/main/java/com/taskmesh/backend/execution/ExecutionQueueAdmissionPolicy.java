package com.taskmesh.backend.execution;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;

/**
 * Durable admission control for transitions into QUEUED.
 *
 * Every participating admission transaction must hold
 * the same PostgreSQL transaction-level advisory lock
 * until its lifecycle transition commits or rolls back.
 *
 * The caller must persist the transition in the
 * enclosing transaction.
 *
 * A limit of zero disables admission limiting.
 */
@Component
public class ExecutionQueueAdmissionPolicy {

    private static final int LOCK_NAMESPACE =
            0x544D5155;

    private static final int LOCK_RESOURCE = 1;

    public static final int MAX_CONFIGURED_LIMIT =
            1_000_000;

    private final JdbcTemplate jdbc;

    private final int maximumQueued;

    public ExecutionQueueAdmissionPolicy(
            JdbcTemplate jdbc,

            @Value("${taskmesh.execution.queue.max-queued:1000}")
            int maximumQueued
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        if (maximumQueued < 0
                || maximumQueued > MAX_CONFIGURED_LIMIT) {

            throw new IllegalArgumentException(
                    "Invalid maximum queued execution limit"
            );
        }

        this.maximumQueued = maximumQueued;
    }

    public int maximumQueued() {

        return maximumQueued;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public boolean tryAdmit() {

        if (maximumQueued == 0) {

            return true;
        }

        String isolation = jdbc.queryForObject(
                "SHOW transaction_isolation",
                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Queue admission requires READ_COMMITTED"
            );
        }

        /*
         * Serialize admission checks across backend
         * instances sharing the same database.
         */
        jdbc.queryForList(
                """
                SELECT pg_advisory_xact_lock(?, ?)
                """,

                LOCK_NAMESPACE,

                LOCK_RESOURCE
        );

        /*
         * Count only as many rows as necessary to
         * determine whether capacity is exhausted.
         */
        Long occupied = jdbc.queryForObject(
                """
                SELECT COUNT(*)

                FROM (

                    SELECT 1

                    FROM job_executions

                    WHERE status = 'QUEUED'

                    LIMIT ?

                ) occupied
                """,

                Long.class,

                maximumQueued
        );

        return Objects.requireNonNull(occupied)
                < maximumQueued;
    }
}
