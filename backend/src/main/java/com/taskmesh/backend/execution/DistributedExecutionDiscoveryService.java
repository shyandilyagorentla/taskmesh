package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Read-only discovery of potentially dispatchable
 * distributed executions.
 *
 * Discovery is advisory. Assignment publication
 * and ownership establishment must independently
 * revalidate all relevant durable state.
 */
@Component
public class DistributedExecutionDiscoveryService {

    public static final int MAX_BATCH_SIZE = 100;

    public record Cursor(
            int priorityWeight,
            Instant availableAt,
            long executionRowId
    ) {

        public Cursor {

            if (priorityWeight != 10
                    && priorityWeight != 20
                    && priorityWeight != 30
                    && priorityWeight != 40) {

                throw new IllegalArgumentException(
                        "Invalid discovery cursor priority"
                );
            }

            Objects.requireNonNull(availableAt);

            if (executionRowId <= 0) {

                throw new IllegalArgumentException(
                        "Invalid discovery cursor execution ID"
                );
            }
        }
    }

    public record Candidate(
            long executionRowId,
            UUID executionId,
            long jobId,
            JobType jobType,
            JobPriority priority,
            int priorityWeight,
            long executionVersion,
            int nextAttemptNumber,
            int timeoutSeconds,
            Instant availableAt
    ) {

        public Cursor cursor() {

            return new Cursor(
                    priorityWeight,
                    availableAt,
                    executionRowId
            );
        }
    }

    public record Page(
            List<Candidate> candidates,
            Optional<Cursor> nextCursor
    ) {

        public Page {

            candidates = List.copyOf(candidates);

            Objects.requireNonNull(nextCursor);
        }

        public boolean hasMore() {

            return nextCursor.isPresent();
        }
    }

    private final JdbcTemplate jdbc;

    public DistributedExecutionDiscoveryService(
            JdbcTemplate jdbc
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /**
     * Discovers one bounded page.
     *
     * A null cursor starts at the highest-priority
     * currently eligible execution.
     *
     * Database time is authoritative for eligibility.
     */
    @Transactional(readOnly = true)
    public Page discover(
            int limit,
            Cursor after
    ) {

        if (limit < 1 || limit > MAX_BATCH_SIZE) {

            throw new IllegalArgumentException(
                    "Discovery limit must be between 1 and 100"
            );
        }

        String sql = """
                SELECT
                    e.id,
                    e.execution_id,
                    e.job_id,
                    e.job_type,
                    e.priority,
                    e.priority_weight,
                    e.version,
                    e.attempt_count,
                    e.timeout_seconds,
                    e.available_at

                FROM job_executions e

                JOIN jobs j
                    ON j.id = e.job_id

                WHERE e.status = 'QUEUED'
                  AND j.status = 'ACTIVE'

                  AND (
                      e.execution_engine = 'DISTRIBUTED'
                      OR (
                          e.execution_engine IS NULL
                          AND e.attempt_count = 0
                      )
                  )

                  AND e.available_at
                      <= statement_timestamp()

                  AND e.queued_at IS NOT NULL

                  AND e.queued_at
                      <= statement_timestamp()

                  AND e.attempt_count
                      < e.max_retries + 1

                  AND NOT EXISTS (
                      SELECT 1
                      FROM execution_attempts a
                      WHERE a.execution_id = e.id
                        AND a.status = 'RUNNING'
                  )

                  AND NOT EXISTS (
                      SELECT 1
                      FROM execution_leases l
                      WHERE l.execution_id = e.id
                        AND l.status IN ('ACTIVE', 'REVOKED')
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM execution_assignment_intents i
                      WHERE i.execution_row_id = e.id
                        AND i.status = 'OPEN'
                  )
                """;

        List<Object> arguments =
                new ArrayList<>();

        if (after != null) {

            sql += """
                    AND (
                        e.priority_weight < ?

                        OR (
                            e.priority_weight = ?
                            AND e.available_at > ?
                        )

                        OR (
                            e.priority_weight = ?
                            AND e.available_at = ?
                            AND e.id > ?
                        )
                    )
                    """;

            OffsetDateTime availableAt =
                    OffsetDateTime.ofInstant(
                            after.availableAt(),
                            ZoneOffset.UTC
                    );

            arguments.add(after.priorityWeight());
            arguments.add(after.priorityWeight());
            arguments.add(availableAt);
            arguments.add(after.priorityWeight());
            arguments.add(availableAt);
            arguments.add(after.executionRowId());
        }

        sql += """
                ORDER BY
                    e.priority_weight DESC,
                    e.available_at ASC,
                    e.id ASC

                LIMIT ?
                """;

        // Fetch one extra row to determine whether
        // another discovery page is available.
        arguments.add(limit + 1);

        List<Candidate> rows = jdbc.query(
                sql,

                (rs, rowNumber) -> new Candidate(
                        rs.getLong("id"),

                        rs.getObject(
                                "execution_id",
                                UUID.class
                        ),

                        rs.getLong("job_id"),

                        JobType.valueOf(
                                rs.getString("job_type")
                        ),

                        JobPriority.valueOf(
                                rs.getString("priority")
                        ),

                        rs.getInt("priority_weight"),

                        rs.getLong("version"),

                        rs.getInt("attempt_count") + 1,

                        rs.getInt("timeout_seconds"),

                        rs.getObject(
                                "available_at",
                                OffsetDateTime.class
                        ).toInstant()
                ),

                arguments.toArray()
        );

        boolean hasMore = rows.size() > limit;

        List<Candidate> candidates = List.copyOf(
                rows.subList(
                        0,
                        Math.min(rows.size(), limit)
                )
        );

        Optional<Cursor> nextCursor = hasMore
                ? Optional.of(
                        candidates.getLast().cursor()
                )
                : Optional.empty();

        return new Page(
                candidates,
                nextCursor
        );
    }
}
