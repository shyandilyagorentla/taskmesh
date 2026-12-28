package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.LogLevel;
import com.taskmesh.common.execution.JsonValueSnapshot;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;

import java.util.Map;
import java.util.UUID;

/**
 * Internal transactional persistence boundary for
 * structured execution logs.
 *
 * This service does not authenticate external callers.
 * Future ingestion boundaries must establish caller
 * authorization and worker ownership before appending.
 */
@Service
public class ExecutionLogService {

    private com.taskmesh.backend.realtime.RealtimeSignals realtimeSignals;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    void configureRealtimeSignals(
            com.taskmesh.backend.realtime.RealtimeSignals signals
    ) {
        this.realtimeSignals = signals;
    }


    public static final int MAX_SOURCE_LENGTH = 100;

    public static final int MAX_MESSAGE_LENGTH = 8000;

    public static final int MAX_CONTEXT_BYTES = 16384;

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    private static final Instant MIN_LOGGED_AT =
            Instant.parse("0001-01-01T00:00:00Z");

    private static final Instant MAX_LOGGED_AT =
            Instant.parse("9999-12-31T23:59:59.999999Z");

    private static final JsonMapper MAPPER =
            JsonMapper.builder().build();

    private final JdbcTemplate jdbc;

    public ExecutionLogService(JdbcTemplate jdbc) {

        this.jdbc = jdbc;
    }

    public record AppendRequest(

            UUID logId,

            UUID executionId,

            Long attemptId,

            LogLevel level,

            String source,

            String message,

            Map<String, Object> context,

            UUID correlationId,

            Instant loggedAt

    ) {}

    public record AppendResult(

            long id,

            UUID logId,

            boolean duplicate

    ) {}

    public enum FailureReason {

        INVALID_REQUEST,

        EXECUTION_NOT_FOUND,

        ATTEMPT_MISMATCH,

        LOG_ID_CONFLICT
    }

    public static final class AppendException
            extends RuntimeException {

        private final FailureReason reason;

        public AppendException(
                FailureReason reason
        ) {

            super(
                    "Execution log append rejected: "
                            + reason.name()
            );

            this.reason = reason;
        }

        public FailureReason reason() {

            return reason;
        }
    }

    private record Validated(

            UUID logId,

            UUID executionId,

            Long attemptId,

            LogLevel level,

            String source,

            String message,

            String contextJson,

            UUID correlationId,

            Instant loggedAt

    ) {}

    private record ExistingLog(

            long id,

            boolean identical

    ) {}

    /**
     * Participate in the caller's transaction.
     *
     * A successful insert is durable only after the
     * enclosing transaction commits.
     *
     * READ_COMMITTED permits a fresh read following
     * a concurrent unique-key conflict.
     */
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public AppendResult append(AppendRequest request) {

        Validated entry = validate(request);

        validateDatabaseContext(
                entry.contextJson()
        );

        long executionRowId = resolveExecution(
                entry.executionId()
        );

        validateAttempt(
                executionRowId,
                entry.attemptId()
        );

        var timestamp = entry.loggedAt()
                .atOffset(ZoneOffset.UTC);

        var inserted = jdbc.query(
                """
                INSERT INTO execution_logs (
                    log_id,
                    execution_id,
                    attempt_id,
                    log_level,
                    source,
                    message,
                    context,
                    correlation_id,
                    logged_at
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?,
                    CAST(? AS jsonb),
                    ?, ?
                )
                ON CONFLICT (log_id) DO NOTHING
                RETURNING id
                """,

                (rs, row) -> rs.getLong("id"),

                entry.logId(),

                executionRowId,

                entry.attemptId(),

                entry.level().name(),

                entry.source(),

                entry.message(),

                entry.contextJson(),

                entry.correlationId(),

                timestamp
        );

        if (!inserted.isEmpty()) {

            if (realtimeSignals != null) {
                realtimeSignals.afterCommit(
                        com.taskmesh.backend.realtime.RealtimeSignals
                                .Change.LOGS
                );
            }

            return new AppendResult(
                    inserted.getFirst(),
                    entry.logId(),
                    false
            );
        }

        /*
         * Compare every immutable payload field.
         *
         * JSONB comparison is structural, so object
         * key ordering is irrelevant.
         *
         * No existing log is ever overwritten.
         */
        var existing = jdbc.query(
                """
                SELECT id,

                    (
                        execution_id = ?

                        AND attempt_id IS NOT DISTINCT FROM
                            CAST(? AS bigint)

                        AND log_level = ?

                        AND source = ?

                        AND message = ?

                        AND context = CAST(? AS jsonb)

                        AND correlation_id IS NOT DISTINCT FROM
                            CAST(? AS uuid)

                        AND logged_at = ?
                    ) AS identical

                FROM execution_logs

                WHERE log_id = ?
                """,

                (rs, row) -> new ExistingLog(
                        rs.getLong("id"),
                        rs.getBoolean("identical")
                ),

                executionRowId,

                entry.attemptId(),

                entry.level().name(),

                entry.source(),

                entry.message(),

                entry.contextJson(),

                entry.correlationId(),

                timestamp,

                entry.logId()
        );

        if (existing.size() != 1
                || !existing.getFirst().identical()) {

            throw rejected(
                    FailureReason.LOG_ID_CONFLICT
            );
        }

        return new AppendResult(
                existing.getFirst().id(),
                entry.logId(),
                true
        );
    }

    private long resolveExecution(UUID executionId) {

        var rows = jdbc.query(
                """
                SELECT id
                FROM job_executions
                WHERE execution_id = ?
                """,

                (rs, row) -> rs.getLong("id"),

                executionId
        );

        if (rows.size() != 1) {

            throw rejected(
                    FailureReason.EXECUTION_NOT_FOUND
            );
        }

        return rows.getFirst();
    }

    private void validateAttempt(
            long executionRowId,
            Long attemptId
    ) {

        /*
         * Execution-level logs need not belong to
         * a worker attempt. This also supports the
         * current local execution engine.
         */
        if (attemptId == null) {

            return;
        }

        Long count = jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM execution_attempts
                WHERE id = ?
                  AND execution_id = ?
                """,

                Long.class,

                attemptId,

                executionRowId
        );

        if (count == null || count != 1L) {

            throw rejected(
                    FailureReason.ATTEMPT_MISMATCH
            );
        }

        /*
         * The existing composite foreign key also
         * enforces this relationship during insertion.
         */
    }

    private void validateDatabaseContext(
            String contextJson
    ) {

        /*
         * JSONB canonicalization can add whitespace.
         * Validate the exact PostgreSQL storage
         * representation as well as serialized input.
         */
        Boolean valid = jdbc.queryForObject(
                """
                SELECT
                    jsonb_typeof(value) = 'object'
                    AND octet_length(value::text) <= ?
                FROM (
                    SELECT CAST(? AS jsonb) AS value
                ) normalized
                """,

                Boolean.class,

                MAX_CONTEXT_BYTES,

                contextJson
        );

        if (!Boolean.TRUE.equals(valid)) {

            throw rejected(
                    FailureReason.INVALID_REQUEST
            );
        }
    }

    private static Validated validate(
            AppendRequest request
    ) {

        if (request == null

                || invalidUuid(request.logId())

                || invalidUuid(request.executionId())

                || request.attemptId() != null
                    && request.attemptId() <= 0

                || request.level() == null

                || invalidText(
                        request.source(),
                        MAX_SOURCE_LENGTH
                )

                || invalidText(
                        request.message(),
                        MAX_MESSAGE_LENGTH
                )

                || request.context() == null

                || request.correlationId() != null
                    && invalidUuid(
                            request.correlationId()
                    )

                || request.loggedAt() == null

                || request.loggedAt().isBefore(
                        MIN_LOGGED_AT
                )

                || request.loggedAt().isAfter(
                        MAX_LOGGED_AT
                )) {

            throw rejected(
                    FailureReason.INVALID_REQUEST
            );
        }

        final String contextJson;

        try {

            Map<String, Object> snapshot =
                    JsonValueSnapshot.copyObject(
                            request.context()
                    );

            contextJson =
                    MAPPER.writeValueAsString(snapshot);

        } catch (RuntimeException exception) {

            throw rejected(
                    FailureReason.INVALID_REQUEST
            );
        }

        if (contextJson.getBytes(
                StandardCharsets.UTF_8
        ).length > MAX_CONTEXT_BYTES) {

            throw rejected(
                    FailureReason.INVALID_REQUEST
            );
        }

        return new Validated(

                request.logId(),

                request.executionId(),

                request.attemptId(),

                request.level(),

                request.source(),

                request.message(),

                contextJson,

                request.correlationId(),

                request.loggedAt()
                        .truncatedTo(ChronoUnit.MICROS)
        );
    }

    private static boolean invalidUuid(UUID value) {

        return value == null
                || NIL_UUID.equals(value);
    }

    private static boolean invalidText(
            String value,
            int maxLength
    ) {

        return value == null
                || value.isBlank()
                || value.length() > maxLength
                || value.indexOf('\0') >= 0;
    }

    private static AppendException rejected(
            FailureReason reason
    ) {

        return new AppendException(reason);
    }
}
