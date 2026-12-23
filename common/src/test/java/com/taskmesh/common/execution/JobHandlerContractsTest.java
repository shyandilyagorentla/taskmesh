package com.taskmesh.common.execution;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class JobHandlerContractsTest {

    private JobExecutionContext context(
            Map<String, Object> payload
    ) {

        return new JobExecutionContext(
                UUID.randomUUID(),
                1L,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                payload,
                1,
                Instant.parse("2030-01-01T10:00:00Z"),
                new ExecutionControl(
                        Duration.ofSeconds(30)
                )
        );
    }

    private JobHandler handler(JobType type) {

        return new JobHandler() {

            @Override
            public JobType type() {

                return type;
            }

            @Override
            public JobHandlerResult execute(
                    JobExecutionContext context
            ) {

                context.checkpoint();

                return JobHandlerResult.success(
                        Map.of("processed", true)
                );
            }
        };
    }

    @Test
    void shouldDeepCopyNestedJsonObjectsAndArrays() {

        List<Object> items = new ArrayList<>();

        items.add("original");

        Map<String, Object> nested =
                new LinkedHashMap<>();

        nested.put("items", items);

        Map<String, Object> source =
                new LinkedHashMap<>();

        source.put("nested", nested);

        var copy = JsonValueSnapshot.copyObject(source);

        items.set(0, "modified");
        nested.put("additional", true);
        source.clear();

        Map<?, ?> copiedNested =
                (Map<?, ?>) copy.get("nested");

        assertEquals(
                List.of("original"),
                copiedNested.get("items")
        );

        assertFalse(
                copiedNested.containsKey("additional")
        );

        assertThrows(
                UnsupportedOperationException.class,
                () -> copy.put("new", true)
        );

        assertThrows(
                UnsupportedOperationException.class,
                copiedNested::clear
        );

        assertThrows(
                UnsupportedOperationException.class,
                ((List<?>) copiedNested.get("items"))::clear
        );
    }

    @Test
    void shouldPreserveJsonNullValues() {

        Map<String, Object> source =
                new LinkedHashMap<>();

        source.put("nullable", null);
        source.put(
                "array",
                Arrays.asList("value", null)
        );

        var result = JsonValueSnapshot.copyObject(source);

        assertTrue(result.containsKey("nullable"));
        assertNull(result.get("nullable"));

        assertEquals(
                Arrays.asList("value", null),
                result.get("array")
        );
    }

    @Test
    void shouldRejectUnsupportedJsonObjects() {

        assertThrows(
                IllegalArgumentException.class,
                () -> JsonValueSnapshot.copyObject(
                        Map.of("value", new Object())
                )
        );
    }

    @Test
    void shouldRejectNonStringObjectKeys() {

        assertThrows(
                IllegalArgumentException.class,
                () -> JsonValueSnapshot.copyObject(
                        Map.of(
                                "nested",
                                Map.of(123, "invalid")
                        )
                )
        );
    }

    @Test
    void shouldRejectNonFiniteNumbers() {

        for (Number value : List.of(
                Double.NaN,
                Double.POSITIVE_INFINITY,
                Float.NEGATIVE_INFINITY
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> JsonValueSnapshot.copyObject(
                            Map.of("number", value)
                    )
            );
        }
    }

    @Test
    void shouldRejectCyclicJsonStructures() {

        Map<String, Object> cycle =
                new LinkedHashMap<>();

        cycle.put("self", cycle);

        assertThrows(
                IllegalArgumentException.class,
                () -> JsonValueSnapshot.copyObject(cycle)
        );
    }

    @Test
    void shouldValidateExecutionContextIdentity() {

        for (long jobId : new long[]{0, -1}) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> new JobExecutionContext(
                            UUID.randomUUID(),
                            jobId,
                            JobType.SIMULATION,
                            JobPriority.NORMAL,
                            Map.of(),
                            1,
                            Instant.now(),
                            new ExecutionControl(
                                    Duration.ofSeconds(30)
                            )
                    )
            );
        }

        for (int attempt : new int[]{0, -1, 12}) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> new JobExecutionContext(
                            UUID.randomUUID(),
                            1L,
                            JobType.SIMULATION,
                            JobPriority.NORMAL,
                            Map.of(),
                            attempt,
                            Instant.now(),
                            new ExecutionControl(
                                    Duration.ofSeconds(30)
                            )
                    )
            );
        }
    }

    @Test
    void shouldProtectExecutionContextPayload() {

        List<Object> values = new ArrayList<>();

        values.add(10);

        var context = context(
                Map.of("values", values)
        );

        values.add(20);

        assertEquals(
                List.of(10),
                context.payload().get("values")
        );

        assertThrows(
                UnsupportedOperationException.class,
                () -> context.payload().clear()
        );
    }

    @Test
    void shouldAllowCheckpointBeforeDeadline() {

        AtomicLong clock = new AtomicLong(1000);

        ExecutionControl control = new ExecutionControl(
                Duration.ofNanos(100),
                clock::get
        );

        clock.set(1099);

        assertFalse(control.isTimedOut());

        assertDoesNotThrow(control::check);
    }

    @Test
    void shouldDetectTimeoutAtExactDeadline() {

        AtomicLong clock = new AtomicLong(1000);

        ExecutionControl control = new ExecutionControl(
                Duration.ofNanos(100),
                clock::get
        );

        clock.set(1100);

        assertTrue(control.isTimedOut());

        var error = assertThrows(
                JobHandlerException.class,
                control::check
        );

        assertEquals(
                JobHandlerException.Code.TIMED_OUT,
                error.getCode()
        );

        assertTrue(error.isRetryable());
    }

    @Test
    void shouldDetectExplicitCancellation() {

        ExecutionControl control = new ExecutionControl(
                Duration.ofSeconds(30)
        );

        control.cancel();

        assertTrue(control.isCancellationRequested());

        var error = assertThrows(
                JobHandlerException.class,
                control::check
        );

        assertEquals(
                JobHandlerException.Code.CANCELLED,
                error.getCode()
        );

        assertFalse(error.isRetryable());
    }

    @Test
    void shouldDetectThreadInterruptionWithoutClearingIt() {

        ExecutionControl control = new ExecutionControl(
                Duration.ofSeconds(30)
        );

        Thread.currentThread().interrupt();

        try {

            var error = assertThrows(
                    JobHandlerException.class,
                    control::check
            );

            assertEquals(
                    JobHandlerException.Code.CANCELLED,
                    error.getCode()
            );

            assertTrue(
                    Thread.currentThread().isInterrupted()
            );

        } finally {

            Thread.interrupted();
        }
    }

    @Test
    void shouldRejectInvalidTimeoutDurations() {

        for (Duration timeout : List.of(
                Duration.ZERO,
                Duration.ofSeconds(-1),
                Duration.ofDays(2)
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> new ExecutionControl(timeout)
            );
        }
    }

    @Test
    void shouldProtectStructuredHandlerResults() {

        Map<String, Object> output =
                new LinkedHashMap<>();

        output.put("count", 10);

        JobHandlerResult result =
                JobHandlerResult.success(output);

        output.put("count", 20);

        assertEquals(
                10,
                result.output().get("count")
        );

        assertThrows(
                UnsupportedOperationException.class,
                () -> result.output().clear()
        );
    }

    @Test
    void shouldClassifyRetryableAndPermanentFailures() {

        for (var code : JobHandlerException.Code.values()) {

            JobHandlerException error =
                    new JobHandlerException(
                            code,
                            "Controlled failure"
                    );

            boolean expected =
                    code == JobHandlerException.Code.TIMED_OUT
                    || code == JobHandlerException.Code.TRANSIENT_FAILURE;

            assertEquals(expected, error.isRetryable());
            assertEquals(code, error.getCode());
        }
    }

    @Test
    void shouldResolveAndExecuteRegisteredHandler() {

        JobHandler simulation =
                handler(JobType.SIMULATION);

        JobHandlerRegistry registry =
                new JobHandlerRegistry(
                        List.of(simulation)
                );

        assertEquals(1, registry.size());

        assertSame(
                simulation,
                registry.resolve(JobType.SIMULATION)
        );

        var result = registry
                .resolve(JobType.SIMULATION)
                .execute(context(Map.of()));

        assertEquals(
                true,
                result.output().get("processed")
        );
    }

    @Test
    void shouldRejectDuplicateHandlerRegistrations() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new JobHandlerRegistry(
                        List.of(
                                handler(JobType.SIMULATION),
                                handler(JobType.SIMULATION)
                        )
                )
        );
    }

    @Test
    void shouldRejectMissingHandlerResolution() {

        JobHandlerRegistry registry =
                new JobHandlerRegistry(List.of());

        var error = assertThrows(
                JobHandlerException.class,
                () -> registry.resolve(JobType.CHECKSUM)
        );

        assertEquals(
                JobHandlerException.Code.HANDLER_NOT_FOUND,
                error.getCode()
        );

        assertFalse(error.isRetryable());
    }

    @Test
    void shouldValidateCompleteHandlerRegistration() {

        List<JobHandler> handlers = Arrays
                .stream(JobType.values())
                .map(this::handler)
                .toList();

        JobHandlerRegistry registry =
                new JobHandlerRegistry(handlers);

        assertEquals(
                JobType.values().length,
                registry.size()
        );

        assertDoesNotThrow(registry::requireComplete);

        assertThrows(
                UnsupportedOperationException.class,
                () -> registry.supportedTypes().clear()
        );
    }

    @Test
    void shouldRejectIncompleteHandlerRegistration() {

        JobHandlerRegistry registry =
                new JobHandlerRegistry(
                        List.of(
                                handler(JobType.SIMULATION)
                        )
                );

        assertThrows(
                IllegalStateException.class,
                registry::requireComplete
        );
    }
}
