package com.taskmesh.common.execution;

import com.taskmesh.common.domain.ExecutionEngine;
import com.taskmesh.common.domain.LogLevel;

import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.UUID;

/**
 * Immutable execution-scoped structured log.
 *
 * This is a shared internal data contract, not an
 * authenticated worker submission or ownership grant.
 */
public record StructuredExecutionLog(

        UUID logId,

        UUID executionId,

        ExecutionEngine engine,

        Long attemptId,

        int attemptNumber,

        UUID correlationId,

        LogLevel level,

        String source,

        String message,

        Map<String, Object> context,

        Instant loggedAt

) {

    public static final int MAX_SOURCE_LENGTH = 100;

    public static final int MAX_MESSAGE_LENGTH = 8000;

    public static final int MAX_CONTEXT_BYTES = 16384;

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    private static final JsonMapper MAPPER =
            JsonMapper.builder().build();

    private static final Instant MIN_TIMESTAMP =
            Instant.parse("0001-01-01T00:00:00Z");

    private static final Instant MAX_TIMESTAMP =
            Instant.parse(
                    "9999-12-31T23:59:59.999999Z"
            );

    public StructuredExecutionLog {

        requireUuid(logId, "logId");
        requireUuid(executionId, "executionId");

        if (engine == null) {

            throw invalid("engine");
        }

        if (attemptNumber < 1
                || attemptNumber > 11) {

            throw invalid("attemptNumber");
        }

        switch (engine) {

            case LOCAL -> {

                if (attemptId != null) {

                    throw invalid("local attemptId");
                }
            }

            case DISTRIBUTED -> {

                if (attemptId == null
                        || attemptId <= 0) {

                    throw invalid(
                            "distributed attemptId"
                    );
                }
            }
        }

        requireUuid(
                correlationId,
                "correlationId"
        );

        if (level == null) {

            throw invalid("level");
        }

        requireText(
                source,
                MAX_SOURCE_LENGTH,
                "source"
        );

        requireText(
                message,
                MAX_MESSAGE_LENGTH,
                "message"
        );

        if (context == null) {

            throw invalid("context");
        }

        try {

            context = JsonValueSnapshot.copyObject(
                    context
            );

            byte[] serialized = MAPPER
                    .writeValueAsString(context)
                    .getBytes(StandardCharsets.UTF_8);

            if (serialized.length
                    > MAX_CONTEXT_BYTES) {

                throw invalid("context size");
            }

        } catch (RuntimeException exception) {

            /*
             * Avoid echoing arbitrary context values
             * into validation error messages.
             */
            throw invalid("context");
        }

        if (loggedAt == null

                || loggedAt.isBefore(
                        MIN_TIMESTAMP
                )

                || loggedAt.isAfter(
                        MAX_TIMESTAMP
                )) {

            throw invalid("loggedAt");
        }

        loggedAt = loggedAt.truncatedTo(
                ChronoUnit.MICROS
        );
    }

    /**
     * Create a new log using execution-level
     * correlation when no explicit trace exists.
     *
     * Retries must reuse the returned record rather
     * than invoking this factory again.
     */
    public static StructuredExecutionLog create(

            UUID executionId,

            ExecutionEngine engine,

            Long attemptId,

            int attemptNumber,

            UUID correlationId,

            LogLevel level,

            String source,

            String message,

            Map<String, Object> context,

            Instant loggedAt

    ) {

        return new StructuredExecutionLog(

                UUID.randomUUID(),

                executionId,

                engine,

                attemptId,

                attemptNumber,

                correlationId == null
                        ? executionId
                        : correlationId,

                level,

                source,

                message,

                context,

                loggedAt
        );
    }

    private static void requireUuid(
            UUID value,
            String field
    ) {

        if (value == null
                || NIL_UUID.equals(value)) {

            throw invalid(field);
        }
    }

    private static void requireText(

            String value,

            int limit,

            String field

    ) {

        if (value == null
                || value.isBlank()
                || value.length() > limit
                || value.indexOf('\0') >= 0) {

            throw invalid(field);
        }
    }

    private static IllegalArgumentException invalid(
            String field
    ) {

        return new IllegalArgumentException(
                "Invalid structured execution log: "
                        + field
        );
    }
}
