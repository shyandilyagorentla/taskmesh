package com.taskmesh.common.execution.handler;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;

import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class CoreJobHandlersTest {

    private final JobHandler simulation =
            new SimulationJobHandler();

    private final JobHandler data =
            new DataProcessingJobHandler();

    private final JobHandler checksum =
            new ChecksumJobHandler();

    private JobExecutionContext context(
            JobHandler handler,
            Map<String, Object> payload
    ) {

        return context(
                handler,
                payload,
                new ExecutionControl(
                        Duration.ofSeconds(30)
                )
        );
    }

    private JobExecutionContext context(
            JobHandler handler,
            Map<String, Object> payload,
            ExecutionControl control
    ) {

        return new JobExecutionContext(
                UUID.randomUUID(),
                1L,
                handler.type(),
                JobPriority.NORMAL,
                payload,
                1,
                Instant.parse("2030-01-01T10:00:00Z"),
                control
        );
    }

    private Map<String, Object> execute(
            JobHandler handler,
            Map<String, Object> payload
    ) {

        return handler.execute(
                context(handler, payload)
        ).output();
    }

    private void invalid(
            JobHandler handler,
            Map<String, Object> payload
    ) {

        var exception = assertThrows(
                JobHandlerException.class,
                () -> execute(handler, payload)
        );

        assertEquals(
                JobHandlerException.Code.INVALID_PAYLOAD,
                exception.getCode()
        );

        assertFalse(exception.isRetryable());
    }

    private void assertDecimal(
            String expected,
            Object actual
    ) {

        assertInstanceOf(
                BigDecimal.class,
                actual
        );

        assertEquals(
                0,
                new BigDecimal(expected)
                        .compareTo((BigDecimal) actual)
        );
    }

    // SIMULATION: 6 tests

    @Test
    void shouldExecuteSuccessfulSimulation() {

        var result = execute(
                simulation,
                Map.of("durationMs", 10)
        );

        assertEquals("SIMULATION", result.get("handler"));
        assertEquals(true, result.get("processed"));
        assertEquals(10L, result.get("durationMs"));
        assertEquals(1, result.get("attemptNumber"));
    }

    @Test
    void shouldRejectInvalidSimulationDurations() {

        invalid(simulation, Map.of());

        for (Object duration : List.of(
                -1, 10001, 1.5, "500"
        )) {

            invalid(
                    simulation,
                    Map.of("durationMs", duration)
            );
        }
    }

    @Test
    void shouldClassifyControlledSimulationFailures() {

        for (String mode : List.of(
                "TRANSIENT", "PERMANENT"
        )) {

            var error = assertThrows(
                    JobHandlerException.class,
                    () -> execute(
                            simulation,
                            Map.of(
                                    "durationMs", 0,
                                    "failureMode", mode
                            )
                    )
            );

            assertEquals(
                    mode.equals("TRANSIENT")
                            ? JobHandlerException.Code.TRANSIENT_FAILURE
                            : JobHandlerException.Code.PERMANENT_FAILURE,
                    error.getCode()
            );

            assertEquals(
                    mode.equals("TRANSIENT"),
                    error.isRetryable()
            );
        }
    }

    @Test
    void shouldRejectUnsupportedSimulationFields() {

        invalid(
                simulation,
                Map.of(
                        "durationMs", 0,
                        "command", "unsupported"
                )
        );

        invalid(
                simulation,
                Map.of(
                        "durationMs", 0,
                        "failureMode", "UNKNOWN"
                )
        );
    }

    @Test
    void shouldRejectCancelledSimulation() {

        var context = context(
                simulation,
                Map.of("durationMs", 0)
        );

        context.control().cancel();

        var error = assertThrows(
                JobHandlerException.class,
                () -> simulation.execute(context)
        );

        assertEquals(
                JobHandlerException.Code.CANCELLED,
                error.getCode()
        );
    }

    @Test
    void shouldRejectSimulationAfterDeadline() {

        AtomicLong clock = new AtomicLong();

        ExecutionControl control =
                new ExecutionControl(
                        Duration.ofNanos(100),
                        clock::get
                );

        var context = context(
                simulation,
                Map.of("durationMs", 0),
                control
        );

        clock.set(100);

        var error = assertThrows(
                JobHandlerException.class,
                () -> simulation.execute(context)
        );

        assertEquals(
                JobHandlerException.Code.TIMED_OUT,
                error.getCode()
        );

        assertTrue(error.isRetryable());
    }

    // DATA_PROCESSING: 6 tests

    @Test
    void shouldCalculateExactDecimalSum() {

        var result = execute(
                data,
                Map.of(
                        "operation", "SUM",
                        "values", List.of(
                                new BigDecimal("0.1"),
                                new BigDecimal("0.2"),
                                new BigDecimal("0.3")
                        )
                )
        );

        assertDecimal("0.6", result.get("result"));
        assertEquals(3, result.get("count"));
    }

    @Test
    void shouldCalculateAverage() {

        var result = execute(
                data,
                Map.of(
                        "operation", "AVERAGE",
                        "values", List.of(10, 20, 30, 40)
                )
        );

        assertDecimal("25", result.get("result"));
    }

    @Test
    void shouldCalculateMinimumAndMaximum() {

        List<Integer> values = List.of(
                -20, 10, 35, -5
        );

        assertDecimal(
                "-20",
                execute(
                        data,
                        Map.of(
                                "operation", "MIN",
                                "values", values
                        )
                ).get("result")
        );

        assertDecimal(
                "35",
                execute(
                        data,
                        Map.of(
                                "operation", "MAX",
                                "values", values
                        )
                ).get("result")
        );
    }

    @Test
    void shouldScaleAllNumericValues() {

        var result = execute(
                data,
                Map.of(
                        "operation", "SCALE",
                        "values", List.of(2, -4, 6),
                        "factor", new BigDecimal("1.5")
                )
        );

        List<?> scaled =
                (List<?>) result.get("result");

        assertEquals(3, scaled.size());

        assertDecimal("3", scaled.get(0));
        assertDecimal("-6", scaled.get(1));
        assertDecimal("9", scaled.get(2));

        assertThrows(
                UnsupportedOperationException.class,
                scaled::clear
        );
    }

    @Test
    void shouldRejectInvalidDataProcessingPayloads() {

        invalid(data, Map.of());

        for (Object values : List.of(
                List.of(),
                List.of("not numeric"),
                Collections.nCopies(1001, 1),
                "invalid"
        )) {

            invalid(
                    data,
                    Map.of(
                            "operation", "SUM",
                            "values", values
                    )
            );
        }

        invalid(
                data,
                Map.of(
                        "operation", "UNKNOWN",
                        "values", List.of(1)
                )
        );

        invalid(
                data,
                Map.of(
                        "operation", "SCALE",
                        "values", List.of(1)
                )
        );

        invalid(
                data,
                Map.of(
                        "operation", "SUM",
                        "values", List.of(1),
                        "factor", 2
                )
        );

        invalid(
                data,
                Map.of(
                        "operation", "SUM",
                        "values",
                        List.of(new BigDecimal("1E+1000"))
                )
        );
    }

    @Test
    void shouldRespectDataProcessingCancellation() {

        var context = context(
                data,
                Map.of(
                        "operation", "SUM",
                        "values", List.of(1, 2, 3)
                )
        );

        context.control().cancel();

        var error = assertThrows(
                JobHandlerException.class,
                () -> data.execute(context)
        );

        assertEquals(
                JobHandlerException.Code.CANCELLED,
                error.getCode()
        );
    }

    // CHECKSUM: 6 tests

    @Test
    void shouldGenerateKnownSha256Digest() {

        var result = execute(
                checksum,
                Map.of(
                        "input", "abc",
                        "algorithm", "SHA-256"
                )
        );

        assertEquals(
                "ba7816bf8f01cfea414140de5dae2223b"
                        + "00361a396177a9cb410ff61f20015ad",
                result.get("checksum")
        );

        assertEquals(3, result.get("inputBytes"));
    }

    @Test
    void shouldGenerateKnownSha512Digest() {

        var result = execute(
                checksum,
                Map.of(
                        "input", "abc",
                        "algorithm", "SHA-512"
                )
        );

        assertEquals(
                "ddaf35a193617abacc417349ae204131"
                        + "12e6fa4e89a97ea20a9eeee64b55d39a"
                        + "2192992a274fc1a836ba3c23a3feebbd"
                        + "454d4423643ce80e2a9ac94fa54ca49f",
                result.get("checksum")
        );
    }

    @Test
    void shouldSupportEmptyInputAndDefaultAlgorithm() {

        var result = execute(
                checksum,
                Map.of("input", "")
        );

        assertEquals(
                "SHA-256",
                result.get("algorithm")
        );

        assertEquals(
                "e3b0c44298fc1c149afbf4c8996fb924"
                        + "27ae41e4649b934ca495991b7852b855",
                result.get("checksum")
        );

        assertEquals(0, result.get("inputBytes"));
    }

    @Test
    void shouldProcessUtf8AndMultipleChunks()
            throws Exception {

        String input = "Åäö".repeat(2000);

        byte[] bytes = input.getBytes(
                StandardCharsets.UTF_8
        );

        String expected = HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256")
                        .digest(bytes)
        );

        var result = execute(
                checksum,
                Map.of("input", input)
        );

        assertEquals(
                bytes.length,
                result.get("inputBytes")
        );

        assertEquals(
                expected,
                result.get("checksum")
        );
    }

    @Test
    void shouldRejectInvalidChecksumPayloads() {

        invalid(checksum, Map.of());

        invalid(
                checksum,
                Map.of("input", 123)
        );

        invalid(
                checksum,
                Map.of(
                        "input", "abc",
                        "algorithm", "MD5"
                )
        );

        invalid(
                checksum,
                Map.of("input", "a".repeat(32769))
        );

        invalid(
                checksum,
                Map.of("input", "é".repeat(20000))
        );

        invalid(
                checksum,
                Map.of(
                        "input", "abc",
                        "file", "unsupported"
                )
        );
    }

    @Test
    void shouldRespectChecksumCancellation() {

        var context = context(
                checksum,
                Map.of("input", "abc")
        );

        context.control().cancel();

        var error = assertThrows(
                JobHandlerException.class,
                () -> checksum.execute(context)
        );

        assertEquals(
                JobHandlerException.Code.CANCELLED,
                error.getCode()
        );
    }
}
