package com.taskmesh.common.execution.handler;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class AdditionalJobHandlersTest {

    private final JobHandler report =
            new ReportGenerationJobHandler();

    private final JobHandler batch =
            new BatchProcessingJobHandler();

    private final JobHandler health =
            new HealthCheckJobHandler();

    private JobExecutionContext context(
            JobHandler handler,
            Map<String, Object> payload
    ) {

        return new JobExecutionContext(
                UUID.randomUUID(),
                1L,
                handler.type(),
                JobPriority.NORMAL,
                payload,
                1,
                Instant.parse("2030-01-01T10:00:00Z"),
                new ExecutionControl(
                        Duration.ofSeconds(30)
                )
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

        var error = assertThrows(
                JobHandlerException.class,
                () -> execute(handler, payload)
        );

        assertEquals(
                JobHandlerException.Code.INVALID_PAYLOAD,
                error.getCode()
        );

        assertFalse(error.isRetryable());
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

    private void assertCancelled(
            JobHandler handler,
            Map<String, Object> payload
    ) {

        var context = context(handler, payload);

        context.control().cancel();

        var error = assertThrows(
                JobHandlerException.class,
                () -> handler.execute(context)
        );

        assertEquals(
                JobHandlerException.Code.CANCELLED,
                error.getCode()
        );
    }

    // REPORT_GENERATION: 6 tests

    @Test
    void shouldGenerateCompleteStatisticalReport() {

        var result = execute(
                report,
                Map.of(
                        "title", "Test Report",
                        "values", List.of(50, 10, 30, 20, 40)
                )
        );

        assertEquals(
                "REPORT_GENERATION",
                result.get("handler")
        );

        assertEquals(
                "Test Report",
                result.get("title")
        );

        Map<?, ?> statistics =
                (Map<?, ?>) result.get("statistics");

        assertEquals(5, statistics.get("count"));

        assertDecimal("150", statistics.get("sum"));
        assertDecimal("30", statistics.get("mean"));
        assertDecimal("30", statistics.get("median"));
        assertDecimal("10", statistics.get("minimum"));
        assertDecimal("50", statistics.get("maximum"));
        assertDecimal("40", statistics.get("range"));

        assertThrows(
                UnsupportedOperationException.class,
                statistics::clear
        );
    }

    @Test
    void shouldCalculateMedianForEvenDataset() {

        var result = execute(
                report,
                Map.of(
                        "values",
                        List.of(40, 10, 20, 30)
                )
        );

        Map<?, ?> statistics =
                (Map<?, ?>) result.get("statistics");

        assertDecimal("25", statistics.get("median"));

        assertEquals(
                "Statistical Report",
                result.get("title")
        );
    }

    @Test
    void shouldHandleSingleValueDataset() {

        var result = execute(
                report,
                Map.of("values", List.of(7))
        );

        Map<?, ?> statistics =
                (Map<?, ?>) result.get("statistics");

        assertEquals(1, statistics.get("count"));

        assertDecimal("7", statistics.get("sum"));
        assertDecimal("7", statistics.get("mean"));
        assertDecimal("7", statistics.get("median"));
        assertDecimal("0", statistics.get("range"));
    }

    @Test
    void shouldPreserveNegativeAndFractionalValues() {

        var result = execute(
                report,
                Map.of(
                        "values",
                        List.of(
                                new BigDecimal("-1.5"),
                                new BigDecimal("0.5"),
                                new BigDecimal("2.5")
                        )
                )
        );

        Map<?, ?> statistics =
                (Map<?, ?>) result.get("statistics");

        assertDecimal("1.5", statistics.get("sum"));
        assertDecimal("0.5", statistics.get("mean"));
        assertDecimal("0.5", statistics.get("median"));
        assertDecimal("-1.5", statistics.get("minimum"));
        assertDecimal("2.5", statistics.get("maximum"));
        assertDecimal("4", statistics.get("range"));
    }

    @Test
    void shouldRejectInvalidReportPayloads() {

        invalid(report, Map.of());

        invalid(
                report,
                Map.of("values", List.of())
        );

        invalid(
                report,
                Map.of("values", List.of("invalid"))
        );

        invalid(
                report,
                Map.of(
                        "values",
                        Collections.nCopies(1001, 1)
                )
        );

        invalid(
                report,
                Map.of(
                        "title", " ",
                        "values", List.of(1)
                )
        );

        invalid(
                report,
                Map.of(
                        "title", "a".repeat(121),
                        "values", List.of(1)
                )
        );

        invalid(
                report,
                Map.of(
                        "values", List.of(1),
                        "filePath", "unsupported"
                )
        );
    }

    @Test
    void shouldRespectReportCancellation() {

        assertCancelled(
                report,
                Map.of("values", List.of(1, 2, 3))
        );
    }

    // BATCH_PROCESSING: 6 tests

    @Test
    void shouldProcessUppercaseAndLowercaseOperations() {

        var uppercase = execute(
                batch,
                Map.of(
                        "operation", "UPPERCASE",
                        "items", List.of("TaskMesh", "hello")
                )
        );

        assertEquals(
                List.of("TASKMESH", "HELLO"),
                uppercase.get("results")
        );

        assertEquals(
                2,
                uppercase.get("processedCount")
        );

        var lowercase = execute(
                batch,
                Map.of(
                        "operation", "LOWERCASE",
                        "items", List.of("TASKMESH", "HELLO")
                )
        );

        assertEquals(
                List.of("taskmesh", "hello"),
                lowercase.get("results")
        );
    }

    @Test
    void shouldTrimItemsWithoutChangingOrder() {

        var result = execute(
                batch,
                Map.of(
                        "operation", "TRIM",
                        "items", List.of(
                                "  first ",
                                "\tsecond\n",
                                "   "
                        )
                )
        );

        assertEquals(
                List.of("first", "second", ""),
                result.get("results")
        );
    }

    @Test
    void shouldReverseTextAndPreserveSurrogatePairs() {

        var result = execute(
                batch,
                Map.of(
                        "operation", "REVERSE",
                        "items", List.of(
                                "TaskMesh",
                                "A\uD83D\uDE00B"
                        )
                )
        );

        assertEquals(
                List.of(
                        "hseMksaT",
                        "B\uD83D\uDE00A"
                ),
                result.get("results")
        );
    }

    @Test
    void shouldCountUnicodeCodePoints() {

        var result = execute(
                batch,
                Map.of(
                        "operation", "LENGTH",
                        "items", List.of(
                                "TaskMesh",
                                "",
                                "A\uD83D\uDE00B"
                        )
                )
        );

        assertEquals(
                List.of(8, 0, 3),
                result.get("results")
        );

        assertThrows(
                UnsupportedOperationException.class,
                ((List<?>) result.get("results"))::clear
        );
    }

    @Test
    void shouldRejectInvalidAndOversizedBatchPayloads() {

        invalid(batch, Map.of());

        invalid(
                batch,
                Map.of(
                        "operation", "UNKNOWN",
                        "items", List.of("hello")
                )
        );

        invalid(
                batch,
                Map.of(
                        "operation", "TRIM",
                        "items", List.of()
                )
        );

        invalid(
                batch,
                Map.of(
                        "operation", "TRIM",
                        "items", List.of(123)
                )
        );

        invalid(
                batch,
                Map.of(
                        "operation", "TRIM",
                        "items", Collections.nCopies(1001, "a")
                )
        );

        invalid(
                batch,
                Map.of(
                        "operation", "TRIM",
                        "items", List.of("a".repeat(1025))
                )
        );

        invalid(
                batch,
                Map.of(
                        "operation", "TRIM",
                        "items",
                        Collections.nCopies(
                                33,
                                "a".repeat(1024)
                        )
                )
        );

        invalid(
                batch,
                Map.of(
                        "operation", "TRIM",
                        "items", List.of("hello"),
                        "command", "unsupported"
                )
        );
    }

    @Test
    void shouldRespectBatchCancellation() {

        assertCancelled(
                batch,
                Map.of(
                        "operation", "UPPERCASE",
                        "items", List.of("hello")
                )
        );
    }

    // HEALTH_CHECK: 6 tests

    @Test
    void shouldReturnAllDiagnosticsByDefault() {

        var result = execute(
                health,
                Map.of()
        );

        assertEquals(
                "HEALTH_CHECK",
                result.get("handler")
        );

        assertEquals("UP", result.get("status"));
        assertEquals("ALL", result.get("check"));

        assertInstanceOf(
                Map.class,
                result.get("runtime")
        );

        assertInstanceOf(
                Map.class,
                result.get("memory")
        );
    }

    @Test
    void shouldReturnRuntimeOnlyWhenRequested() {

        var result = execute(
                health,
                Map.of("check", "RUNTIME")
        );

        assertTrue(result.containsKey("runtime"));
        assertFalse(result.containsKey("memory"));

        Map<?, ?> runtime =
                (Map<?, ?>) result.get("runtime");

        assertEquals(
                Runtime.version().feature(),
                runtime.get("javaVersion")
        );

        assertTrue(
                ((Number) runtime
                        .get("availableProcessors"))
                        .intValue() >= 1
        );

        assertTrue(
                ((Number) runtime
                        .get("uptimeMs"))
                        .longValue() >= 0
        );
    }

    @Test
    void shouldReturnMemoryOnlyWhenRequested() {

        var result = execute(
                health,
                Map.of("check", "MEMORY")
        );

        assertTrue(result.containsKey("memory"));
        assertFalse(result.containsKey("runtime"));

        Map<?, ?> memory =
                (Map<?, ?>) result.get("memory");

        long used = ((Number) memory
                .get("usedBytes")).longValue();

        long committed = ((Number) memory
                .get("committedBytes")).longValue();

        long maximum = ((Number) memory
                .get("maxBytes")).longValue();

        assertTrue(used >= 0);
        assertTrue(committed >= used);

        assertTrue(
                maximum == -1
                || maximum >= committed
        );
    }

    @Test
    void shouldExposeOnlyApprovedDiagnosticFields() {

        var result = execute(
                health,
                Map.of("check", "ALL")
        );

        assertEquals(
                java.util.Set.of(
                        "handler",
                        "status",
                        "check",
                        "runtime",
                        "memory"
                ),
                result.keySet()
        );

        Map<?, ?> runtime =
                (Map<?, ?>) result.get("runtime");

        assertEquals(
                java.util.Set.of(
                        "javaVersion",
                        "availableProcessors",
                        "uptimeMs"
                ),
                runtime.keySet()
        );

        Map<?, ?> memory =
                (Map<?, ?>) result.get("memory");

        assertEquals(
                java.util.Set.of(
                        "usedBytes",
                        "committedBytes",
                        "maxBytes"
                ),
                memory.keySet()
        );
    }

    @Test
    void shouldRejectUnsupportedHealthChecks() {

        invalid(
                health,
                Map.of("check", "UNKNOWN")
        );

        invalid(
                health,
                Map.of("check", 123)
        );

        invalid(
                health,
                Map.of("environmentVariables", true)
        );

        invalid(
                health,
                Map.of("url", "unsupported")
        );
    }

    @Test
    void shouldRespectHealthCheckCancellation() {

        assertCancelled(
                health,
                Map.of("check", "ALL")
        );
    }
}
