package com.taskmesh.common.execution;

import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

public final class WorkerExecutionResultCodec {

    public static final int REPORT_VERSION = 1;

    public static final int MAX_REPORT_BYTES =
            1048576 + 65536;

    private static final Instant MIN_TIMESTAMP =
            Instant.parse("1970-01-01T00:00:00Z");

    private static final Instant MAX_TIMESTAMP =
            Instant.parse("9999-12-31T23:59:59.999999Z");

    private static final Set<String> REPORT_FIELDS =
            Set.of(
                    "reportVersion",
                    "reportId",
                    "assignmentEventId",
                    "executionId",
                    "jobId",
                    "attemptId",
                    "attemptNumber",
                    "workerId",
                    "workerInstanceId",
                    "fencingToken",
                    "executionVersion",
                    "startedAt",
                    "finishedAt",
                    "outcome"
            );

    private static final Set<String> OUTCOME_FIELDS =
            Set.of(
                    "output",
                    "errorCode",
                    "errorMessage"
            );

    private final JsonMapper mapper =
            JsonMapper.builder()
                    .enable(
                            StreamReadFeature
                                    .STRICT_DUPLICATE_DETECTION
                    )
                    .enable(
                            DeserializationFeature
                                    .FAIL_ON_TRAILING_TOKENS
                    )
                    .enable(
                            DeserializationFeature
                                    .USE_BIG_DECIMAL_FOR_FLOATS
                    )
                    .build();

    public byte[] encode(WorkerExecutionResult report) {

        Objects.requireNonNull(report);

        Map<String, Object> fields =
                new LinkedHashMap<>();

        fields.put("reportVersion", REPORT_VERSION);
        fields.put("reportId", report.reportId().toString());

        fields.put(
                "assignmentEventId",
                report.assignmentEventId().toString()
        );

        fields.put(
                "executionId",
                report.executionId().toString()
        );

        fields.put("jobId", report.jobId());
        fields.put("attemptId", report.attemptId());
        fields.put("attemptNumber", report.attemptNumber());
        fields.put("workerId", report.workerId());

        fields.put(
                "workerInstanceId",
                report.workerInstanceId().toString()
        );

        fields.put("fencingToken", report.fencingToken());

        fields.put(
                "executionVersion",
                report.executionVersion()
        );

        fields.put(
                "startedAt",
                canonicalTimestamp(report.startedAt())
        );

        fields.put(
                "finishedAt",
                canonicalTimestamp(report.finishedAt())
        );

        var outcome = report.outcome();

        Map<String, Object> outcomeFields =
                new LinkedHashMap<>();

        outcomeFields.put(
                "output",
                outcome.successful()
                        ? outcome.result().output()
                        : null
        );

        outcomeFields.put(
                "errorCode",
                outcome.errorCode() == null
                        ? null
                        : outcome.errorCode().name()
        );

        outcomeFields.put(
                "errorMessage",
                outcome.errorMessage()
        );

        fields.put("outcome", outcomeFields);

        byte[] bytes = mapper.writeValueAsBytes(fields);

        validateSize(bytes);

        return bytes;
    }

    public WorkerExecutionResult decode(byte[] bytes) {

        validateSize(bytes);

        try {

            String json = StandardCharsets.UTF_8
                    .newDecoder()
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();

            Map<?, ?> root = mapper.readValue(
                    json,
                    Map.class
            );

            requireFields(root, REPORT_FIELDS);

            if (integer(root, "reportVersion")
                    != REPORT_VERSION) {

                throw invalid();
            }

            long attemptNumber =
                    integer(root, "attemptNumber");

            if (attemptNumber < 1
                    || attemptNumber > 11) {

                throw invalid();
            }

            return new WorkerExecutionResult(
                    uuid(root, "reportId"),
                    uuid(root, "assignmentEventId"),
                    uuid(root, "executionId"),
                    integer(root, "jobId"),
                    integer(root, "attemptId"),
                    (int) attemptNumber,
                    string(root, "workerId"),
                    uuid(root, "workerInstanceId"),
                    integer(root, "fencingToken"),
                    integer(root, "executionVersion"),
                    timestamp(root, "startedAt"),
                    timestamp(root, "finishedAt"),
                    decodeOutcome(root.get("outcome"))
            );

        } catch (
                CharacterCodingException
                | RuntimeException exception
        ) {

            throw invalid();
        }
    }

    private HandlerExecutionOutcome decodeOutcome(
            Object value
    ) {

        if (!(value instanceof Map<?, ?> fields)) {

            throw invalid();
        }

        requireFields(fields, OUTCOME_FIELDS);

        Object output = fields.get("output");

        Object code = fields.get("errorCode");

        Object message = fields.get("errorMessage");

        if (output instanceof Map<?, ?> result
                && code == null
                && message == null) {

            Map<String, Object> payload =
                    new LinkedHashMap<>();

            for (var entry : result.entrySet()) {

                if (!(entry.getKey() instanceof String key)) {

                    throw invalid();
                }

                payload.put(key, entry.getValue());
            }

            return HandlerExecutionOutcome.success(
                    JobHandlerResult.success(payload)
            );
        }

        if (output == null
                && code instanceof String errorCode
                && message instanceof String errorMessage) {

            return HandlerExecutionOutcome.failure(
                    JobHandlerException.Code.valueOf(
                            errorCode
                    ),
                    errorMessage
            );
        }

        throw invalid();
    }

    private static void requireFields(
            Map<?, ?> fields,
            Set<String> expected
    ) {

        if (fields == null
                || !fields.keySet().equals(expected)) {

            throw invalid();
        }
    }

    private static String string(
            Map<?, ?> fields,
            String field
    ) {

        if (!(fields.get(field) instanceof String value)) {

            throw invalid();
        }

        return value;
    }

    private static long integer(
            Map<?, ?> fields,
            String field
    ) {

        Object value = fields.get(field);

        if (value instanceof Integer number) {

            return number.longValue();
        }

        if (value instanceof Long number) {

            return number;
        }

        // Reject fractional values, numeric strings
        // and integers outside the signed long range.
        throw invalid();
    }

    private static UUID uuid(
            Map<?, ?> fields,
            String field
    ) {

        String raw = string(fields, field);

        UUID value = UUID.fromString(raw);

        if (!value.toString().equals(raw)) {

            throw invalid();
        }

        return value;
    }

    private static Instant timestamp(
            Map<?, ?> fields,
            String field
    ) {

        String raw = string(fields, field);

        Instant value = Instant.parse(raw);

        if (!canonicalTimestamp(value).equals(raw)) {

            throw invalid();
        }

        return value;
    }

    private static String canonicalTimestamp(
            Instant value
    ) {

        if (value.isBefore(MIN_TIMESTAMP)
                || value.isAfter(MAX_TIMESTAMP)) {

            throw invalid();
        }

        return value.truncatedTo(
                ChronoUnit.MICROS
        ).toString();
    }

    private static void validateSize(byte[] bytes) {

        if (bytes == null
                || bytes.length == 0
                || bytes.length > MAX_REPORT_BYTES) {

            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {

        return new IllegalArgumentException(
                "Invalid worker execution result JSON"
        );
    }
}
