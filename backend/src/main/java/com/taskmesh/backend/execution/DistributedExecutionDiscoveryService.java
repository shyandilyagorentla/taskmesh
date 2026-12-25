package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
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
 * Bounded, advisory distributed execution discovery.
 *
 * Aging-enabled discovery freezes its reference
 * timestamp across a complete pagination sweep.
 *
 * Assignment dispatch remains responsible for
 * authoritative transactional eligibility checks.
 */
@Component
public class DistributedExecutionDiscoveryService {

    public static final int MAX_BATCH_SIZE = 100;

    /**
     * For aged discovery, priorityWeight and availableAt
     * represent the effective weight and eligible-since
     * ordering key respectively.
     */
    public record Cursor(
            int priorityWeight,
            Instant availableAt,
            long executionRowId,
            Instant agingReferenceTime
    ) {

        public Cursor(
                int priorityWeight,
                Instant availableAt,
                long executionRowId
        ) {

            this(
                    priorityWeight,
                    availableAt,
                    executionRowId,
                    null
            );
        }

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
            Instant availableAt,
            int effectivePriorityWeight,
            Instant eligibleSince,
            Instant agingReferenceTime
    ) {

        public Candidate(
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

            this(
                    executionRowId,
                    executionId,
                    jobId,
                    jobType,
                    priority,
                    priorityWeight,
                    executionVersion,
                    nextAttemptNumber,
                    timeoutSeconds,
                    availableAt,
                    priorityWeight,
                    availableAt,
                    null
            );
        }

        public Cursor cursor() {

            return new Cursor(
                    effectivePriorityWeight,
                    eligibleSince,
                    executionRowId,
                    agingReferenceTime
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

    private final boolean agingEnabled;

    public DistributedExecutionDiscoveryService(
            JdbcTemplate jdbc
    ) {

        this(jdbc, false);
    }

    @Autowired
    public DistributedExecutionDiscoveryService(
            JdbcTemplate jdbc,

            @Value("${taskmesh.execution.priority-aging.enabled:true}")
            boolean agingEnabled
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.agingEnabled = agingEnabled;
    }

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

        if (after != null
                && agingEnabled
                    != (after.agingReferenceTime() != null)) {

            throw new IllegalArgumentException(
                    "Cursor priority aging mode mismatch"
            );
        }

        OffsetDateTime referenceTime = null;

        if (agingEnabled) {

            referenceTime = after == null

                    ? Objects.requireNonNull(
                            jdbc.queryForObject(
                                    "SELECT statement_timestamp()",
                                    OffsetDateTime.class
                            )
                    )

                    : OffsetDateTime.ofInstant(
                            after.agingReferenceTime(),
                            ZoneOffset.UTC
                    );
        }

        final Instant sweepReference =
                referenceTime == null

                        ? null

                        : referenceTime.toInstant();

        String weightSql = agingEnabled

                ? ExecutionPriorityAgingPolicy
                        .EFFECTIVE_WEIGHT_SQL

                : "e.priority_weight";

        String timeSql = agingEnabled

                ? ExecutionPriorityAgingPolicy
                        .ELIGIBLE_SINCE_SQL

                : "e.available_at";

        String sql = """
                WITH aging AS (

                    SELECT COALESCE(
                        CAST(? AS timestamptz),
                        statement_timestamp()
                    ) AS reference_time
                ),

                ranked AS (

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
                        e.available_at,

                        %s AS effective_priority_weight,

                        %s AS eligible_since

                    FROM job_executions e

                    JOIN jobs j
                        ON j.id = e.job_id

                    CROSS JOIN aging

                    WHERE e.status = 'QUEUED'
                      AND j.status = 'ACTIVE'

                      AND (
                          e.execution_engine = 'DISTRIBUTED'
                          OR (
                              e.execution_engine IS NULL
                              AND e.attempt_count = 0
                          )
                      )

                      AND e.available_at <= LEAST(
                          aging.reference_time,
                          statement_timestamp()
                      )

                      AND e.queued_at IS NOT NULL

                      AND e.queued_at <= LEAST(
                          aging.reference_time,
                          statement_timestamp()
                      )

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
                )

                SELECT *

                FROM ranked

                WHERE TRUE

                """.formatted(
                        weightSql,
                        timeSql
                );

        List<Object> arguments =
                new ArrayList<>();

        arguments.add(referenceTime);

        if (after != null) {

            sql += """
                    AND (

                        effective_priority_weight < ?

                        OR (
                            effective_priority_weight = ?
                            AND eligible_since > ?
                        )

                        OR (
                            effective_priority_weight = ?
                            AND eligible_since = ?
                            AND id > ?
                        )
                    )
                    """;

            OffsetDateTime orderingTime =
                    OffsetDateTime.ofInstant(
                            after.availableAt(),
                            ZoneOffset.UTC
                    );

            arguments.add(after.priorityWeight());
            arguments.add(after.priorityWeight());
            arguments.add(orderingTime);
            arguments.add(after.priorityWeight());
            arguments.add(orderingTime);
            arguments.add(after.executionRowId());
        }

        sql += """
                ORDER BY

                    effective_priority_weight DESC,

                    eligible_since ASC,

                    id ASC

                LIMIT ?
                """;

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
                        ).toInstant(),

                        rs.getInt(
                                "effective_priority_weight"
                        ),

                        rs.getObject(
                                "eligible_since",
                                OffsetDateTime.class
                        ).toInstant(),

                        sweepReference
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
