package com.taskmesh.common.execution;

import com.taskmesh.common.execution.WorkerExecutionLogReceipt.Acknowledgment;
import com.taskmesh.common.execution.WorkerExecutionLogReceipt.Disposition;

import tools.jackson.core.StreamReadConstraints;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Strict, bounded identity-only worker log protocol.
 */
public final class WorkerExecutionLogReceiptCodec {

    public static final int PROTOCOL_VERSION = 1;

    public static final int MAX_ACK_BYTES = 1024;

    private static final Set<String> REQUEST_FIELDS =
            Set.of(
                    "protocolVersion",
                    "batchId",
                    "assignmentEventId",
                    "executionId",
                    "jobId",
                    "attemptId",
                    "attemptNumber",
                    "workerId",
                    "workerInstanceId",
                    "fencingToken",
                    "executionVersion"
            );

    private static final Set<String> ACK_FIELDS =
            Set.of("batchId", "disposition");

    private static final JsonMapper MAPPER =
            JsonMapper.builder(
                    JsonFactory.builder()
                            .enable(
                                    StreamReadFeature
                                            .STRICT_DUPLICATE_DETECTION
                            )
                            .streamReadConstraints(
                                    StreamReadConstraints.builder()
                                            .maxNestingDepth(4)
                                            .maxNumberLength(20)
                                            .maxStringLength(4096)
                                            .build()
                            )
                            .build()
            )
            .enable(
                    DeserializationFeature
                            .FAIL_ON_TRAILING_TOKENS
            )
            .build();

    public byte[] encode(
            WorkerExecutionLogReceipt request
    ) {

        Objects.requireNonNull(request);

        Map<String, Object> fields =
                new LinkedHashMap<>();

        fields.put("protocolVersion", PROTOCOL_VERSION);
        fields.put("batchId", request.batchId().toString());
        fields.put("assignmentEventId",
                request.assignmentEventId().toString());
        fields.put("executionId",
                request.executionId().toString());
        fields.put("jobId", request.jobId());
        fields.put("attemptId", request.attemptId());
        fields.put("attemptNumber", request.attemptNumber());
        fields.put("workerId", request.workerId());
        fields.put("workerInstanceId",
                request.workerInstanceId().toString());
        fields.put("fencingToken", request.fencingToken());
        fields.put("executionVersion", request.executionVersion());

        byte[] bytes = MAPPER.writeValueAsBytes(fields);

        validateSize(
                bytes,
                WorkerExecutionLogReceipt.MAX_REQUEST_BYTES
        );

        return bytes;
    }

    public WorkerExecutionLogReceipt decode(byte[] bytes) {

        try {

            Map<?, ?> fields = parse(
                    bytes,
                    WorkerExecutionLogReceipt.MAX_REQUEST_BYTES,
                    REQUEST_FIELDS
            );

            if (integer(fields, "protocolVersion")
                    != PROTOCOL_VERSION) {

                throw invalid();
            }

            long number = integer(fields, "attemptNumber");

            if (number < 1 || number > 11) {

                throw invalid();
            }

            return new WorkerExecutionLogReceipt(

                    uuid(fields, "batchId"),

                    uuid(fields, "assignmentEventId"),

                    uuid(fields, "executionId"),

                    integer(fields, "jobId"),

                    integer(fields, "attemptId"),

                    (int) number,

                    string(fields, "workerId"),

                    uuid(fields, "workerInstanceId"),

                    integer(fields, "fencingToken"),

                    integer(fields, "executionVersion")
            );

        } catch (
                CharacterCodingException
                | RuntimeException exception
        ) {

            throw invalid();
        }
    }

    public byte[] encodeAcknowledgment(
            Acknowledgment acknowledgment
    ) {

        Objects.requireNonNull(acknowledgment);

        byte[] bytes = MAPPER.writeValueAsBytes(
                Map.of(
                        "batchId",
                        acknowledgment.batchId().toString(),

                        "disposition",
                        acknowledgment.disposition().name()
                )
        );

        validateSize(bytes, MAX_ACK_BYTES);

        return bytes;
    }

    public Acknowledgment decodeAcknowledgment(

            byte[] bytes,

            UUID expectedBatchId

    ) {

        try {

            Map<?, ?> fields = parse(
                    bytes,
                    MAX_ACK_BYTES,
                    ACK_FIELDS
            );

            var acknowledgment = new Acknowledgment(

                    uuid(fields, "batchId"),

                    Disposition.valueOf(
                            string(fields, "disposition")
                    )
            );

            if (!acknowledgment.batchId()
                    .equals(expectedBatchId)) {

                throw invalid();
            }

            return acknowledgment;

        } catch (
                CharacterCodingException
                | RuntimeException exception
        ) {

            throw invalid();
        }
    }

    private static Map<?, ?> parse(

            byte[] bytes,

            int maximum,

            Set<String> required

    ) throws CharacterCodingException {

        validateSize(bytes, maximum);

        String json = StandardCharsets.UTF_8
                .newDecoder()
                .decode(ByteBuffer.wrap(bytes))
                .toString();

        Map<?, ?> fields = MAPPER.readValue(
                json, Map.class
        );

        if (fields == null
                || !fields.keySet().equals(required)) {

            throw invalid();
        }

        return fields;
    }

    private static String string(
            Map<?, ?> fields,
            String key
    ) {

        if (!(fields.get(key) instanceof String value)) {
            throw invalid();
        }

        return value;
    }

    private static long integer(
            Map<?, ?> fields,
            String key
    ) {

        Object value = fields.get(key);

        if (value instanceof Integer number) {
            return number.longValue();
        }

        if (value instanceof Long number) {
            return number;
        }

        throw invalid();
    }

    private static UUID uuid(
            Map<?, ?> fields,
            String key
    ) {

        String raw = string(fields, key);

        UUID value = UUID.fromString(raw);

        if (!value.toString().equals(raw)) {
            throw invalid();
        }

        return value;
    }

    private static void validateSize(
            byte[] bytes,
            int maximum
    ) {

        if (bytes == null
                || bytes.length == 0
                || bytes.length > maximum) {

            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {

        return new IllegalArgumentException(
                "Invalid worker log receipt protocol"
        );
    }
}
