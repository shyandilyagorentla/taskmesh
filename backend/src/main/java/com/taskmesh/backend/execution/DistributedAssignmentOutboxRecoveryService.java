package com.taskmesh.backend.execution;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;

/**
 * Suppresses publication of assignments whose
 * durable authorization has already been closed.
 *
 * Only outbox rows are locked and modified.
 *
 * Closed assignment intents are read as terminal
 * authorization records.
 *
 * A valid publisher claim must not be revoked.
 *
 * Suppression prevents future publication attempts.
 * It cannot recall a message already sent to Kafka.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed",
        name = "enabled",
        havingValue = "true"
)
public class DistributedAssignmentOutboxRecoveryService {

    public static final int MAX_BATCH_SIZE = 100;

    private static final String SUPPRESS_SQL = """
            WITH candidates AS MATERIALIZED (

                SELECT
                    o.id,

                    CASE i.status

                        WHEN 'EXPIRED'
                            THEN 'ASSIGNMENT_EXPIRED'

                        WHEN 'OBSOLETE'
                            THEN 'ASSIGNMENT_OBSOLETE'

                    END AS reason

                FROM outbox_events o

                JOIN execution_assignment_intents i
                    ON i.event_id = o.event_id

                WHERE o.event_type =
                    'EXECUTION_ASSIGNMENT_REQUESTED'

                  AND o.aggregate_type = 'EXECUTION'

                  AND i.status IN (
                      'EXPIRED',
                      'OBSOLETE'
                  )

                  AND i.closed_at IS NOT NULL
                  AND i.close_reason IS NOT NULL

                  AND (
                      o.status IN ('PENDING', 'FAILED')

                      OR

                      (
                          o.status = 'PROCESSING'

                          AND o.claim_expires_at <=
                              statement_timestamp()
                      )
                  )

                ORDER BY o.id

                LIMIT ?

                FOR UPDATE OF o SKIP LOCKED
            ),

            stamp AS MATERIALIZED (
                SELECT clock_timestamp() AS ts
            )

            UPDATE outbox_events o

            SET status = 'SUPPRESSED',

                suppressed_at = stamp.ts,

                suppression_reason = c.reason,

                claimed_by = NULL,

                claim_token = NULL,

                claimed_at = NULL,

                claim_expires_at = NULL,

                updated_at = GREATEST(
                    o.updated_at,
                    stamp.ts
                ),

                version = o.version + 1

            FROM candidates c, stamp

            WHERE o.id = c.id

              AND (
                  o.status IN ('PENDING', 'FAILED')

                  OR

                  (
                      o.status = 'PROCESSING'

                      AND o.claim_expires_at <=
                          stamp.ts
                  )
              )
            """;

    private final JdbcTemplate jdbc;

    public DistributedAssignmentOutboxRecoveryService(
            JdbcTemplate jdbc
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /**
     * Returns the number of assignment publication
     * records transitioned to SUPPRESSED.
     *
     * Previous publication attempt counts,
     * error information and event payloads remain
     * unchanged.
     */
    @Transactional(
            isolation = Isolation.READ_COMMITTED
    )
    public int suppressClosedAssignments(
            int limit
    ) {

        if (limit < 1 || limit > MAX_BATCH_SIZE) {

            throw new IllegalArgumentException(
                    "Outbox recovery batch size must be between 1 and "
                            + MAX_BATCH_SIZE
            );
        }

        String isolation = jdbc.queryForObject(
                "SHOW transaction_isolation",
                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Outbox recovery requires READ_COMMITTED"
            );
        }

        int updated = jdbc.update(
                SUPPRESS_SQL,
                limit
        );

        if (updated < 0 || updated > limit) {

            throw new IllegalStateException(
                    "Unexpected outbox recovery row count"
            );
        }

        return updated;
    }
}
