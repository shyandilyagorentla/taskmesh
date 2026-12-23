package com.taskmesh.common.execution;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkerExecutionResultCodecTest {

    private static final Instant START =
            Instant.parse("2026-12-23T00:00:00Z");

    private final WorkerExecutionResultCodec codec =
            new WorkerExecutionResultCodec();

    private WorkerExecutionResult report(
            HandlerExecutionOutcome outcome,
            Instant finishedAt
    ) {

        return new WorkerExecutionResult(
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                15L,
                21L,
                1,
                "worker-1",
                UUID.randomUUID(),
                100L,
                4L,
                START,
                finishedAt,
                outcome
        );
    }

    private WorkerExecutionResult successfulReport() {

        return report(
                HandlerExecutionOutcome.success(
                        JobHandlerResult.success(
                                Map.of(
                                        "completed", true,
                                        "values", List.of(1, 2, 3)
                                )
                        )
                ),
                START.plusSeconds(5)
        );
    }

    private String json() {

        return new String(
                codec.encode(successfulReport()),
                StandardCharsets.UTF_8
        );
    }

    private WorkerExecutionResult decode(String json) {

        return codec.decode(
                json.getBytes(StandardCharsets.UTF_8)
        );
    }

    @Test
    void shouldRoundTripSuccessfulResult() {

        var original = successfulReport();

        var decoded = codec.decode(
                codec.encode(original)
        );

        assertEquals(original, decoded);

        assertTrue(decoded.successful());

        assertArrayEquals(
                codec.encode(original),
                codec.encode(original)
        );
    }

    @Test
    void shouldRoundTripAllFailureClassifications() {

        for (var code :
                JobHandlerException.Code.values()) {

            var original = report(
                    HandlerExecutionOutcome.failure(
                            code,
                            "Controlled failure"
                    ),
                    START.plusSeconds(1)
            );

            var decoded = codec.decode(
                    codec.encode(original)
            );

            assertEquals(original, decoded);

            assertEquals(
                    code,
                    decoded.outcome().errorCode()
            );
        }
    }

    @Test
    void shouldRejectUnknownAndMissingFields() {

        String original = json();

        assertThrows(
                IllegalArgumentException.class,
                () -> decode(
                        original.replace(
                                "\"reportVersion\":1,",
                                ""
                        )
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> decode(
                        original.replace(
                                "\"reportVersion\":1,",
                                "\"reportVersion\":1,\"extra\":true,"
                        )
                )
        );
    }

    @Test
    void shouldRejectDuplicateFieldsAndTrailingJson() {

        String original = json();

        assertThrows(
                IllegalArgumentException.class,
                () -> decode(
                        original.replace(
                                "\"reportVersion\":1,",
                                "\"reportVersion\":1,\"reportVersion\":1,"
                        )
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> decode(original + " {}")
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> decode("null")
        );
    }

    @Test
    void shouldRejectUnsupportedReportVersion() {

        String original = json();

        assertThrows(
                IllegalArgumentException.class,
                () -> decode(
                        original.replace(
                                "\"reportVersion\":1",
                                "\"reportVersion\":2"
                        )
                )
        );
    }

    @Test
    void shouldRejectNumericCoercion() {

        String original = json();

        for (String invalid : List.of(
                "\"1\"",
                "1.0",
                "1.5",
                "9223372036854775808",
                "null"
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> decode(
                            original.replace(
                                    "\"attemptNumber\":1,",
                                    "\"attemptNumber\":"
                                            + invalid + ","
                            )
                    )
            );
        }
    }

    @Test
    void shouldNormalizeTimestampsToMicroseconds() {

        Instant finished =
                START.plusNanos(123456789);

        var original = report(
                HandlerExecutionOutcome.success(
                        JobHandlerResult.success(
                                Map.of()
                        )
                ),
                finished
        );

        var decoded = codec.decode(
                codec.encode(original)
        );

        assertEquals(
                START.plusNanos(123456000),
                decoded.finishedAt()
        );

        assertEquals(
                original.reportId(),
                decoded.reportId()
        );
    }

    @Test
    void shouldRejectInvalidOutcomeCombination() {

        String original = json();

        assertThrows(
                IllegalArgumentException.class,
                () -> decode(
                        original.replace(
                                "\"errorCode\":null",
                                "\"errorCode\":\"CANCELLED\""
                        )
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> decode(
                        original.replace(
                                "\"errorMessage\":null",
                                "\"errorMessage\":\"Unexpected error\""
                        )
                )
        );
    }

    @Test
    void shouldRejectInvalidEncodingAndOversizedReports() {

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(null)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(new byte[0])
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        new byte[]{
                                (byte) 0xC3,
                                (byte) 0x28
                        }
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        new byte[
                                WorkerExecutionResultCodec
                                        .MAX_REPORT_BYTES + 1
                        ]
                )
        );

        var oversized = report(
                HandlerExecutionOutcome.success(
                        JobHandlerResult.success(
                                Map.of(
                                        "value",
                                        "a".repeat(
                                                WorkerExecutionResultCodec
                                                        .MAX_REPORT_BYTES
                                        )
                                )
                        )
                ),
                START.plusSeconds(5)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.encode(oversized)
        );
    }
}
