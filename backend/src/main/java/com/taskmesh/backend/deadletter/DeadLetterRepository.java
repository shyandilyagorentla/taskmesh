package com.taskmesh.backend.deadletter;

import com.taskmesh.common.domain.DeadLetterStatus;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Repository
public class DeadLetterRepository {

    private static final int MAX_PAGE_SIZE = 100;

    private final JdbcTemplate jdbc;

    public DeadLetterRepository(JdbcTemplate jdbc) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    private static final RowMapper<DeadLetterEntry> MAPPER =
            (rs, rowNumber) -> {

                OffsetDateTime replayedAt =
                        rs.getObject(
                                "replayed_at",
                                OffsetDateTime.class
                        );

                return new DeadLetterEntry(

                        rs.getLong("execution_row_id"),

                        rs.getLong("job_id"),

                        rs.getObject(
                                "dead_lettered_at",
                                OffsetDateTime.class
                        ).toInstant(),

                        DeadLetterStatus.valueOf(
                                rs.getString("status")
                        ),

                        rs.getObject(
                                "replay_execution_row_id",
                                Long.class
                        ),

                        rs.getObject(
                                "replay_requested_by",
                                Long.class
                        ),

                        rs.getObject(
                                "replay_request_id",
                                UUID.class
                        ),

                        replayedAt == null
                                ? null
                                : replayedAt.toInstant(),

                        rs.getLong("version")
                );
            };


    public record Cursor(

            Instant deadLetteredAt,

            long executionRowId

    ) {

        public Cursor {

            Objects.requireNonNull(deadLetteredAt);

            requirePositive(
                    executionRowId,
                    "executionRowId"
            );
        }
    }


    public record Page(

            List<DeadLetterEntry> entries,

            Cursor nextCursor

    ) {

        public Page {

            entries = List.copyOf(entries);
        }

        public boolean hasMore() {

            return nextCursor != null;
        }
    }


    public Optional<DeadLetterEntry> findByExecutionRowId(
            long executionRowId
    ) {

        requirePositive(
                executionRowId,
                "executionRowId"
        );

        return findOne(
                """
                SELECT d.*

                FROM execution_dead_letters d

                WHERE d.execution_row_id = ?
                """,

                executionRowId
        );
    }


    public Optional<DeadLetterEntry> findByExecutionId(
            UUID executionId
    ) {

        requireUuid(executionId);

        return findOne(
                """
                SELECT d.*

                FROM execution_dead_letters d

                JOIN job_executions e
                  ON e.id = d.execution_row_id

                WHERE e.execution_id = ?
                """,

                executionId
        );
    }


    public Optional<DeadLetterEntry> findByReplayRequestId(
            UUID requestId
    ) {

        requireUuid(requestId);

        return findOne(
                """
                SELECT d.*

                FROM execution_dead_letters d

                WHERE d.replay_request_id = ?
                """,

                requestId
        );
    }


    /**
     * The caller must acquire parent-job and execution
     * locks before acquiring this registry lock.
     */
    @Transactional(
            propagation = Propagation.MANDATORY
    )
    public Optional<DeadLetterEntry> lockByExecutionRowId(
            long executionRowId
    ) {

        requirePositive(
                executionRowId,
                "executionRowId"
        );

        return findOne(
                """
                SELECT d.*

                FROM execution_dead_letters d

                WHERE d.execution_row_id = ?

                FOR UPDATE OF d
                """,

                executionRowId
        );
    }


    /**
     * Stable descending keyset pagination.
     *
     * A null filter means that filter is not applied.
     * The management service must enforce authorization
     * before allowing unscoped owner queries.
     */
    public Page findPage(

            DeadLetterStatus status,

            Long jobId,

            Long ownerId,

            Cursor cursor,

            int limit

    ) {

        if (limit < 1 || limit > MAX_PAGE_SIZE) {

            throw new IllegalArgumentException(
                    "Page size must be between 1 and 100"
            );
        }

        if (jobId != null) {

            requirePositive(jobId, "jobId");
        }

        if (ownerId != null) {

            requirePositive(ownerId, "ownerId");
        }

        StringBuilder sql = new StringBuilder(
                """
                SELECT d.*

                FROM execution_dead_letters d

                JOIN jobs j
                  ON j.id = d.job_id

                WHERE 1 = 1
                """
        );

        List<Object> parameters =
                new ArrayList<>();

        if (status != null) {

            sql.append(
                    " AND d.status = ?"
            );

            parameters.add(status.name());
        }

        if (jobId != null) {

            sql.append(
                    " AND d.job_id = ?"
            );

            parameters.add(jobId);
        }

        if (ownerId != null) {

            sql.append(
                    " AND j.created_by = ?"
            );

            parameters.add(ownerId);
        }

        if (cursor != null) {

            sql.append(
                    """
                     AND (
                         d.dead_lettered_at,
                         d.execution_row_id
                     ) < (?, ?)
                    """
            );

            parameters.add(
                    timestamp(
                            cursor.deadLetteredAt()
                    )
            );

            parameters.add(
                    cursor.executionRowId()
            );
        }

        sql.append(
                """
                 ORDER BY

                     d.dead_lettered_at DESC,

                     d.execution_row_id DESC

                 LIMIT ?
                """
        );

        parameters.add(limit + 1);

        List<DeadLetterEntry> rows = jdbc.query(

                sql.toString(),

                MAPPER,

                parameters.toArray()
        );

        boolean hasMore =
                rows.size() > limit;

        List<DeadLetterEntry> entries =
                List.copyOf(
                        rows.subList(
                                0,
                                Math.min(
                                        rows.size(),
                                        limit
                                )
                        )
                );

        Cursor nextCursor = null;

        if (hasMore) {

            DeadLetterEntry last =
                    entries.getLast();

            nextCursor = new Cursor(

                    last.deadLetteredAt(),

                    last.executionRowId()
            );
        }

        return new Page(
                entries,
                nextCursor
        );
    }


    /**
     * Called inside the replay orchestration transaction.
     *
     * A false result means that the expected registry
     * version or OPEN status no longer matches.
     */
    @Transactional(
            propagation = Propagation.MANDATORY
    )
    public boolean markReplayed(

            long originalExecutionRowId,

            long replayExecutionRowId,

            long requestedBy,

            UUID requestId,

            Instant replayedAt,

            long expectedVersion

    ) {

        requirePositive(
                originalExecutionRowId,
                "originalExecutionRowId"
        );

        requirePositive(
                replayExecutionRowId,
                "replayExecutionRowId"
        );

        requirePositive(
                requestedBy,
                "requestedBy"
        );

        requireUuid(requestId);

        Objects.requireNonNull(replayedAt);

        if (originalExecutionRowId
                == replayExecutionRowId) {

            throw new IllegalArgumentException(
                    "An execution cannot replay itself"
            );
        }

        if (expectedVersion < 0) {

            throw new IllegalArgumentException(
                    "Invalid dead-letter version"
            );
        }

        int updated = jdbc.update(
                """
                UPDATE execution_dead_letters

                SET status = 'REPLAYED',

                    replay_execution_row_id = ?,

                    replay_requested_by = ?,

                    replay_request_id = ?,

                    replayed_at = ?,

                    version = version + 1

                WHERE execution_row_id = ?

                  AND status = 'OPEN'

                  AND version = ?
                """,

                replayExecutionRowId,

                requestedBy,

                requestId,

                timestamp(replayedAt),

                originalExecutionRowId,

                expectedVersion
        );

        if (updated > 1) {

            throw new IllegalStateException(
                    "Unexpected replay update count"
            );
        }

        return updated == 1;
    }


    private Optional<DeadLetterEntry> findOne(
            String sql,
            Object... parameters
    ) {

        List<DeadLetterEntry> rows =
                jdbc.query(
                        sql,
                        MAPPER,
                        parameters
                );

        if (rows.size() > 1) {

            throw new IllegalStateException(
                    "Unexpected duplicate dead-letter entries"
            );
        }

        return rows.stream().findFirst();
    }


    private static void requirePositive(
            long value,
            String field
    ) {

        if (value <= 0) {

            throw new IllegalArgumentException(
                    field + " must be positive"
            );
        }
    }


    private static void requireUuid(UUID value) {

        Objects.requireNonNull(value);

        if (value.equals(new UUID(0L, 0L))) {

            throw new IllegalArgumentException(
                    "Nil UUID is not permitted"
            );
        }
    }


    private static OffsetDateTime timestamp(
            Instant instant
    ) {

        return OffsetDateTime.ofInstant(
                instant,
                ZoneOffset.UTC
        );
    }
}
