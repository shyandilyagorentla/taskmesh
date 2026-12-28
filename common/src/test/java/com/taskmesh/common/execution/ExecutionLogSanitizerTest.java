package com.taskmesh.common.execution;

import com.taskmesh.common.domain.ExecutionEngine;
import com.taskmesh.common.domain.LogLevel;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import java.util.LinkedHashMap;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionLogSanitizerTest {

    private static final String REDACTED =
            ExecutionLogSanitizer.REDACTED;

    private static final String OMITTED =
            ExecutionLogSanitizer.OMITTED_TEXT;

    private static final Map<String, Object> OMITTED_CONTEXT =
            Map.of(
                    "omitted",
                    "context limit exceeded or invalid"
            );

    @Test
    void shouldPreserveOrdinaryDiagnosticMessages() {

        assertEquals(

                "Processed 25 records successfully",

                ExecutionLogSanitizer.sanitizeMessage(
                        "Processed 25 records successfully"
                )
        );

        assertEquals(

                "Execution completed",

                ExecutionLogSanitizer.sanitizeMessage(
                        "  Execution completed  "
                )
        );
    }

    @Test
    void shouldRedactRecognizedCredentialMessages() {

        for (String message : List.of(

                "password=example-value",

                "clientSecret=example-value",

                "Authorization: Bearer example-value",

                "Basic ZXhhbXBsZQ==",

                "api_key: example-value",

                "Cookie: session=example-value",

                "eyJhbGciOiJIUzI1NiJ9."
                        + "eyJzdWIiOiIxIn0.signature",

                "postgres://example:example-value@localhost/db",

                "-----BEGIN PRIVATE KEY-----",

                "pass\u0000word=example-value"

        )) {

            assertEquals(

                    REDACTED,

                    ExecutionLogSanitizer.sanitizeMessage(
                            message
                    ),

                    "Expected complete credential redaction"
            );
        }
    }

    @Test
    void shouldReplaceLogInjectionControlCharacters() {

        String raw = "Started\n"
                + "Unexpected\r"
                + "Content\t"
                + "\u001B[31m"
                + "\u202E"
                + "\u2028"
                + "\u0000"
                + "\uD800"
                + "Finished";

        String sanitized =
                ExecutionLogSanitizer.sanitizeMessage(raw);

        assertTrue(sanitized.contains("Started"));
        assertTrue(sanitized.contains("Finished"));

        assertFalse(

                sanitized.codePoints().anyMatch(
                        codePoint ->

                                Character.isISOControl(codePoint)

                                || Character.getType(codePoint)
                                    == Character.FORMAT

                                || Character.getType(codePoint)
                                    == Character.SURROGATE

                                || Character.getType(codePoint)
                                    == Character.LINE_SEPARATOR

                                || Character.getType(codePoint)
                                    == Character.PARAGRAPH_SEPARATOR
                )
        );
    }

    @Test
    void shouldOmitOversizedMessageWithoutLeakingPrefix() {

        String raw =
                "example-value"
                + "x".repeat(8001);

        String sanitized =
                ExecutionLogSanitizer.sanitizeMessage(raw);

        assertEquals(OMITTED, sanitized);

        assertFalse(
                sanitized.contains("example-value")
        );

        assertEquals(

                8000,

                ExecutionLogSanitizer.sanitizeMessage(
                        "x".repeat(8000)
                ).length()
        );
    }

    @Test
    void shouldUseSafeFallbackForInvalidSourceAndEmptyMessage() {

        for (String invalid : new String[]{

                null,

                "",

                "   ",

                "invalid source",

                "source\ninjection",

                "x".repeat(101),

                "password"
        }) {

            assertEquals(

                    ExecutionLogSanitizer.SAFE_SOURCE,

                    ExecutionLogSanitizer.sanitizeSource(
                            invalid
                    )
            );
        }

        assertEquals(

                "backend.local-executor",

                ExecutionLogSanitizer.sanitizeSource(
                        "backend.local-executor"
                )
        );

        for (String empty : new String[]{

                null,

                "",

                " \t\n"
        }) {

            assertEquals(

                    ExecutionLogSanitizer.EMPTY_MESSAGE,

                    ExecutionLogSanitizer.sanitizeMessage(
                            empty
                    )
            );
        }
    }

    @Test
    void shouldRedactSensitiveContextKeysRecursively() {

        Map<String, Object> input = Map.of(

                "progress", 50,

                "Password", "example-value",

                "nested", Map.of(

                        "api_key", "example-value",

                        "ClientSecret", Map.of(
                                "value", "example-value"
                        ),

                        "items", List.of(

                                Map.of(
                                        "accessToken",
                                        "example-value"
                                )
                        )
                )
        );

        var sanitized =
                ExecutionLogSanitizer.sanitizeContext(input);

        assertEquals(

                Map.of(

                        "progress", 50,

                        "Password", REDACTED,

                        "nested", Map.of(

                                "api_key", REDACTED,

                                "ClientSecret", REDACTED,

                                "items", List.of(

                                        Map.of(
                                                "accessToken",
                                                REDACTED
                                        )
                                )
                        )
                ),

                sanitized
        );

        assertFalse(
                sanitized.toString().contains("example-value")
        );
    }

    @Test
    void shouldRedactCredentialLikeContextStrings() {

        var sanitized =
                ExecutionLogSanitizer.sanitizeContext(

                        Map.of(

                                "description",
                                "Authorization: Bearer example-value",

                                "details", List.of(

                                        "Operation completed",

                                        "password=example-value"
                                )
                        )
                );

        assertEquals(

                Map.of(

                        "description", REDACTED,

                        "details", List.of(

                                "Operation completed",

                                REDACTED
                        )
                ),

                sanitized
        );
    }

    @Test
    void shouldDiscardUnsafeContextKeys() {

        Map<Object, Object> nested =
                new LinkedHashMap<>();

        nested.put(
                42,
                "unsupported key"
        );

        nested.put(
                "invalid\nkey",
                "unsafe key"
        );

        nested.put(
                "x".repeat(65),
                "oversized key"
        );

        nested.put(
                "progress",
                25
        );

        var sanitized =
                ExecutionLogSanitizer.sanitizeContext(

                        Map.of("nested", nested)
                );

        assertEquals(

                Map.of(
                        "nested",
                        Map.of("progress", 25)
                ),

                sanitized
        );
    }

    @Test
    void shouldOmitDeepOrCyclicContext() {

        Map<String, Object> deep =
                Map.of("value", 1);

        for (int i = 0; i < 20; i++) {

            deep = Map.of("nested", deep);
        }

        assertEquals(

                OMITTED_CONTEXT,

                ExecutionLogSanitizer.sanitizeContext(deep)
        );

        Map<String, Object> cyclic =
                new LinkedHashMap<>();

        cyclic.put("self", cyclic);

        assertEquals(

                OMITTED_CONTEXT,

                ExecutionLogSanitizer.sanitizeContext(cyclic)
        );
    }

    @Test
    void shouldOmitExcessiveCollectionEntries() {

        List<Integer> entries =
                java.util.Collections.nCopies(
                        65,
                        1
                );

        assertEquals(

                OMITTED_CONTEXT,

                ExecutionLogSanitizer.sanitizeContext(
                        Map.of("items", entries)
                )
        );

        Map<String, Object> large =
                new LinkedHashMap<>();

        for (int i = 0; i < 65; i++) {

            large.put("field" + i, i);
        }

        assertEquals(

                OMITTED_CONTEXT,

                ExecutionLogSanitizer.sanitizeContext(large)
        );

        List<List<Integer>> nested =
                java.util.Collections.nCopies(

                        10,

                        java.util.Collections.nCopies(20, 1)
                );

        assertEquals(

                OMITTED_CONTEXT,

                ExecutionLogSanitizer.sanitizeContext(
                        Map.of("items", nested)
                )
        );
    }

    @Test
    void shouldOmitOversizedSerializedContext() {

        Map<String, Object> large =
                new LinkedHashMap<>();

        for (int i = 0; i < 20; i++) {

            large.put(
                    "field" + i,
                    "x".repeat(512)
            );
        }

        assertEquals(

                OMITTED_CONTEXT,

                ExecutionLogSanitizer.sanitizeContext(large)
        );

        assertEquals(

                Map.of("value", OMITTED),

                ExecutionLogSanitizer.sanitizeContext(

                        Map.of(
                                "value",
                                "x".repeat(513)
                        )
                )
        );
    }

    @Test
    void shouldReplaceUnsupportedValuesWithoutCallingToString() {

        Object dangerous = new Object() {

            @Override
            public String toString() {

                throw new AssertionError(
                        "Unexpected arbitrary object conversion"
                );
            }
        };

        var sanitized =
                ExecutionLogSanitizer.sanitizeContext(

                        Map.of(

                                "object", dangerous,

                                "nonFinite", Double.NaN,

                                "infinite", Double.POSITIVE_INFINITY,

                                "largeNumber", Double.MAX_VALUE,

                                "tinyNumber", Double.MIN_VALUE
                        )
                );

        for (Object value : sanitized.values()) {

            assertEquals(

                    ExecutionLogSanitizer.OMITTED_VALUE,

                    value
            );
        }

        assertEquals(5, sanitized.size());
    }

    @Test
    void shouldPreserveSafeScalarValuesAndSnapshotContext() {

        List<Object> input =
                new ArrayList<>();

        input.add("original");
        input.add(25);
        input.add(true);

        Map<String, Object> context =
                new LinkedHashMap<>();

        context.put("items", input);
        context.put("durationMs", 100L);

        var sanitized =
                ExecutionLogSanitizer.sanitizeContext(context);

        input.add("changed");
        context.put("unexpected", 1);

        assertEquals(

                List.of("original", 25, true),

                sanitized.get("items")
        );

        assertEquals(

                100L,

                ((Number) sanitized.get("durationMs"))
                        .longValue()
        );

        assertFalse(
                sanitized.containsKey("unexpected")
        );

        assertThrows(

                UnsupportedOperationException.class,

                () -> sanitized.put("unexpected", 1)
        );

        assertThrows(

                UnsupportedOperationException.class,

                () -> ((List<?>) sanitized.get("items"))
                        .clear()
        );
    }

    @Test
    void shouldCreateSanitizedLogWithStableExecutionCorrelation() {

        UUID executionId = UUID.randomUUID();

        Instant now = Instant.parse(
                "2026-12-27T12:00:00.123456789Z"
        );

        var local = ExecutionLogSanitizer.create(

                executionId,

                ExecutionEngine.LOCAL,

                null,

                1,

                null,

                LogLevel.INFO,

                "local-handler",

                "password=example-value",

                Map.of(
                        "apiKey",
                        "example-value"
                ),

                now
        );

        var distributed = ExecutionLogSanitizer.create(

                executionId,

                ExecutionEngine.DISTRIBUTED,

                42L,

                2,

                null,

                LogLevel.WARN,

                "worker-handler",

                "Execution retry started",

                Map.of("progress", 50),

                now
        );

        assertEquals(
                executionId,
                local.correlationId()
        );

        assertEquals(
                executionId,
                distributed.correlationId()
        );

        assertNotEquals(
                local.logId(),
                distributed.logId()
        );

        assertEquals(REDACTED, local.message());

        assertEquals(

                Map.of("apiKey", REDACTED),

                local.context()
        );

        assertNull(local.attemptId());

        assertEquals(42L, distributed.attemptId());

        assertEquals(2, distributed.attemptNumber());

        assertEquals(

                "Execution retry started",

                distributed.message()
        );

        assertEquals(

                Instant.parse(
                        "2026-12-27T12:00:00.123456Z"
                ),

                local.loggedAt()
        );
    }
}
