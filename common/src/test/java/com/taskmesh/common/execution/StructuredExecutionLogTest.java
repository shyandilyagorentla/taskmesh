package com.taskmesh.common.execution;

import com.taskmesh.common.domain.ExecutionEngine;
import com.taskmesh.common.domain.LogLevel;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class StructuredExecutionLogTest {

    private static final Instant NOW =
            Instant.parse(
                    "2026-12-27T12:00:00.123456Z"
            );

    private final UUID executionId =
            UUID.randomUUID();

    private StructuredExecutionLog create(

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

        return StructuredExecutionLog.create(

                executionId,

                engine,

                attemptId,

                attemptNumber,

                correlationId,

                level,

                source,

                message,

                context,

                loggedAt
        );
    }

    private StructuredExecutionLog local(
            int attemptNumber
    ) {

        return create(

                ExecutionEngine.LOCAL,

                null,

                attemptNumber,

                null,

                LogLevel.INFO,

                "local-handler",

                "Execution started",

                Map.of(),

                NOW
        );
    }

    @Test
    void shouldCreateLocalLogWithoutWorkerAttempt() {

        var log = local(1);

        assertNotNull(log.logId());
        assertEquals(executionId, log.executionId());

        assertEquals(
                ExecutionEngine.LOCAL,
                log.engine()
        );

        assertNull(log.attemptId());
        assertEquals(1, log.attemptNumber());
        assertEquals(LogLevel.INFO, log.level());
        assertEquals("local-handler", log.source());
        assertEquals(NOW, log.loggedAt());
    }

    @Test
    void shouldCreateDistributedLogWithDurableAttemptIdentity() {

        var log = create(

                ExecutionEngine.DISTRIBUTED,

                42L,

                3,

                null,

                LogLevel.WARN,

                "worker-handler",

                "Retry attempt started",

                Map.of("progress", 25),

                NOW
        );

        assertEquals(
                ExecutionEngine.DISTRIBUTED,
                log.engine()
        );

        assertEquals(42L, log.attemptId());
        assertEquals(3, log.attemptNumber());

        assertEquals(
                Map.of("progress", 25),
                log.context()
        );
    }

    @Test
    void shouldCorrelateSeparateAttemptsUsingExecutionIdentity() {

        var first = local(1);

        var second = local(2);

        assertNotEquals(
                first.logId(),
                second.logId()
        );

        assertEquals(
                executionId,
                first.correlationId()
        );

        assertEquals(
                first.correlationId(),
                second.correlationId()
        );

        assertEquals(1, first.attemptNumber());

        assertEquals(2, second.attemptNumber());
    }

    @Test
    void shouldPreserveExplicitCorrelationIdentity() {

        UUID correlation = UUID.randomUUID();

        var log = create(

                ExecutionEngine.LOCAL,

                null,

                1,

                correlation,

                LogLevel.INFO,

                "handler",

                "Execution started",

                Map.of(),

                NOW
        );

        assertEquals(
                correlation,
                log.correlationId()
        );

        assertEquals(
                executionId,
                log.executionId()
        );
    }

    @Test
    void shouldRejectMissingOrNilLogIdentities() {

        UUID nil = new UUID(0L, 0L);

        UUID valid = UUID.randomUUID();

        assertThrows(
                IllegalArgumentException.class,

                () -> new StructuredExecutionLog(

                        nil, executionId,

                        ExecutionEngine.LOCAL,

                        null, 1, valid,

                        LogLevel.INFO,

                        "handler", "message",

                        Map.of(), NOW
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> new StructuredExecutionLog(

                        valid, null,

                        ExecutionEngine.LOCAL,

                        null, 1, valid,

                        LogLevel.INFO,

                        "handler", "message",

                        Map.of(), NOW
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> new StructuredExecutionLog(

                        valid, executionId,

                        ExecutionEngine.LOCAL,

                        null, 1, nil,

                        LogLevel.INFO,

                        "handler", "message",

                        Map.of(), NOW
                )
        );
    }

    @Test
    void shouldRejectInvalidEngineAttemptAssociations() {

        assertThrows(
                IllegalArgumentException.class,

                () -> create(

                        ExecutionEngine.LOCAL,

                        10L, 1, null,

                        LogLevel.INFO,

                        "handler", "message",

                        Map.of(), NOW
                )
        );

        for (Long invalidAttempt : new Long[]{
                null, 0L, -1L
        }) {

            assertThrows(
                    IllegalArgumentException.class,

                    () -> create(

                            ExecutionEngine.DISTRIBUTED,

                            invalidAttempt, 1, null,

                            LogLevel.INFO,

                            "handler", "message",

                            Map.of(), NOW
                    )
            );
        }

        assertThrows(
                IllegalArgumentException.class,

                () -> create(

                        null,

                        null, 1, null,

                        LogLevel.INFO,

                        "handler", "message",

                        Map.of(), NOW
                )
        );
    }

    @Test
    void shouldEnforceAttemptNumberBoundaries() {

        assertEquals(1, local(1).attemptNumber());

        assertEquals(11, local(11).attemptNumber());

        assertThrows(
                IllegalArgumentException.class,
                () -> local(0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> local(12)
        );
    }

    @Test
    void shouldRejectInvalidSeveritySourceAndMessage() {

        assertThrows(
                IllegalArgumentException.class,

                () -> create(

                        ExecutionEngine.LOCAL,

                        null, 1, null, null,

                        "handler", "message",

                        Map.of(), NOW
                )
        );

        for (String invalid : new String[]{
                null, "", "   ", "invalid\0text"
        }) {

            assertThrows(
                    IllegalArgumentException.class,

                    () -> create(

                            ExecutionEngine.LOCAL,

                            null, 1, null,

                            LogLevel.INFO,

                            invalid, "message",

                            Map.of(), NOW
                    )
            );

            assertThrows(
                    IllegalArgumentException.class,

                    () -> create(

                            ExecutionEngine.LOCAL,

                            null, 1, null,

                            LogLevel.INFO,

                            "handler", invalid,

                            Map.of(), NOW
                    )
            );
        }
    }

    @Test
    void shouldEnforceSourceAndMessageLengthLimits() {

        var boundary = create(

                ExecutionEngine.LOCAL,

                null, 1, null,

                LogLevel.INFO,

                "s".repeat(100),

                "m".repeat(8000),

                Map.of(), NOW
        );

        assertEquals(
                100,
                boundary.source().length()
        );

        assertEquals(
                8000,
                boundary.message().length()
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> create(

                        ExecutionEngine.LOCAL,

                        null, 1, null,

                        LogLevel.INFO,

                        "s".repeat(101),

                        "message",

                        Map.of(), NOW
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> create(

                        ExecutionEngine.LOCAL,

                        null, 1, null,

                        LogLevel.INFO,

                        "handler",

                        "m".repeat(8001),

                        Map.of(), NOW
                )
        );
    }

    @Test
    void shouldSnapshotNestedContextWithoutRetainingMutableInput() {

        List<Object> items = new ArrayList<>();

        items.add("original");

        Map<String, Object> nested =
                new LinkedHashMap<>();

        nested.put("items", items);

        Map<String, Object> context =
                new LinkedHashMap<>();

        context.put("nested", nested);

        var log = create(

                ExecutionEngine.LOCAL,

                null, 1, null,

                LogLevel.INFO,

                "handler", "message",

                context, NOW
        );

        items.add("changed");

        nested.put("additional", true);

        context.put("another", 100);

        assertEquals(

                Map.of(
                        "nested",

                        Map.of(
                                "items",

                                List.of("original")
                        )
                ),

                log.context()
        );

        assertThrows(
                UnsupportedOperationException.class,

                () -> log.context().put(
                        "unexpected",
                        true
                )
        );
    }

    @Test
    void shouldRejectInvalidOrOversizedStructuredContext() {

        for (Map<String, Object> context :
                List.<Map<String, Object>>of(

                        Map.of(
                                "value",
                                "x".repeat(16385)
                        ),

                        Map.of(
                                "value",
                                new Object()
                        )
                )) {

            assertThrows(
                    IllegalArgumentException.class,

                    () -> create(

                            ExecutionEngine.LOCAL,

                            null, 1, null,

                            LogLevel.INFO,

                            "handler", "message",

                            context, NOW
                    )
            );
        }

        assertThrows(
                IllegalArgumentException.class,

                () -> create(

                        ExecutionEngine.LOCAL,

                        null, 1, null,

                        LogLevel.INFO,

                        "handler", "message",

                        null, NOW
                )
        );
    }

    @Test
    void shouldNormalizeTimestampAndRejectUnsupportedDates() {

        var log = create(

                ExecutionEngine.LOCAL,

                null, 1, null,

                LogLevel.INFO,

                "handler", "message",

                Map.of(),

                Instant.parse(
                        "2026-12-27T12:00:00.123456789Z"
                )
        );

        assertEquals(NOW, log.loggedAt());

        for (Instant invalid : new Instant[]{

                null,

                Instant.MIN,

                Instant.MAX
        }) {

            assertThrows(
                    IllegalArgumentException.class,

                    () -> create(

                            ExecutionEngine.LOCAL,

                            null, 1, null,

                            LogLevel.INFO,

                            "handler", "message",

                            Map.of(), invalid
                    )
            );
        }
    }
}
