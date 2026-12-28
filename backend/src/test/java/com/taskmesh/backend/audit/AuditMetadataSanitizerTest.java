package com.taskmesh.backend.audit;

import com.taskmesh.backend.entity.AuditLog;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;
import com.taskmesh.common.execution.ExecutionLogSanitizer;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class AuditMetadataSanitizerTest {

    private static final String REDACTED =
            AuditMetadataSanitizer.REDACTED;

    private AuditLog draft() {

        var audit = new AuditLog();

        audit.setActorType(AuditActorType.USER);
        audit.setActorUserId(42L);
        audit.setActorIdentifier("user:42");

        audit.setAction("EXECUTION_CANCELLED");
        audit.setResourceType("EXECUTION");

        audit.setResourceId(
                UUID.randomUUID().toString()
        );

        audit.setOutcome(AuditOutcome.SUCCESS);

        audit.setCorrelationId(UUID.randomUUID());

        audit.setOccurredAt(
                Instant.parse("2026-12-27T12:00:00Z")
        );

        audit.setDescription(
                "Authorized execution cancellation"
        );

        return audit;
    }

    @Test
    void shouldRedactRecognizedCredentialFields() {

        var audit = draft();

        Map<String, Object> credentials =
                new LinkedHashMap<>();

        for (String key : List.of(
                "password",
                "Password_Hash",
                "clientSecret",
                "api-key",
                "accessToken",
                "refresh_token",
                "Authorization",
                "sessionId",
                "privateKey",
                "cookie",
                "jdbcUrl"
        )) {

            credentials.put(
                    key,
                    "synthetic-test-value"
            );
        }

        audit.setMetadata(credentials);

        AuditMetadataSanitizer.sanitize(audit);

        assertEquals(
                credentials.keySet(),
                audit.getMetadata().keySet()
        );

        assertTrue(
                audit.getMetadata().values()
                        .stream()
                        .allMatch(REDACTED::equals)
        );
    }

    @Test
    void shouldSanitizeNestedMapsAndArraysAcrossAllStateFields() {

        var audit = draft();

        Map<String, Object> nested = Map.of(
                "execution",
                List.of(
                        Map.of(
                                "status", "RUNNING",
                                "password", "synthetic-hidden"
                        ),
                        List.of(
                                "Bearer synthetic-hidden",
                                "COMPLETED"
                        )
                )
        );

        audit.setPreviousState(nested);
        audit.setNewState(nested);
        audit.setMetadata(nested);

        var expected = Map.of(
                "execution",
                List.of(
                        Map.of(
                                "status", "RUNNING",
                                "password", REDACTED
                        ),
                        List.of(
                                REDACTED,
                                "COMPLETED"
                        )
                )
        );

        AuditMetadataSanitizer.sanitize(audit);

        assertEquals(expected, audit.getPreviousState());
        assertEquals(expected, audit.getNewState());
        assertEquals(expected, audit.getMetadata());
    }

    @Test
    void shouldRemoveRawPayloadsResultsAndRequestData() {

        var audit = draft();

        audit.setMetadata(
                Map.of(
                        "payload",
                        Map.of("unlabeled", "synthetic-hidden"),

                        "resultPayload",
                        List.of("synthetic-hidden"),

                        "requestBody",
                        "synthetic-hidden",

                        "responseBody",
                        "synthetic-hidden",

                        "requestHeaders",
                        Map.of("custom", "synthetic-hidden"),

                        "hasResult",
                        true,

                        "resultRejected",
                        false
                )
        );

        AuditMetadataSanitizer.sanitize(audit);

        for (String key : List.of(
                "payload",
                "resultPayload",
                "requestBody",
                "responseBody",
                "requestHeaders"
        )) {

            assertEquals(
                    REDACTED,
                    audit.getMetadata().get(key)
            );
        }

        assertEquals(
                true,
                audit.getMetadata().get("hasResult")
        );

        assertEquals(
                false,
                audit.getMetadata().get("resultRejected")
        );
    }

    @Test
    void shouldRemoveRawExceptionDetailsButPreserveErrorCodes() {

        var audit = draft();

        audit.setPreviousState(
                Map.of(
                        "errorMessage",
                        "Arbitrary internal failure details",

                        "stackTrace",
                        List.of("Internal implementation"),

                        "exceptionMessage",
                        "Unlabeled confidential value",

                        "errorCode",
                        "HANDLER_FAILURE",

                        "status",
                        "FAILED"
                )
        );

        AuditMetadataSanitizer.sanitize(audit);

        assertEquals(
                Map.of(
                        "errorMessage", REDACTED,
                        "stackTrace", REDACTED,
                        "exceptionMessage", REDACTED,
                        "errorCode", "HANDLER_FAILURE",
                        "status", "FAILED"
                ),
                audit.getPreviousState()
        );
    }

    @Test
    void shouldPreserveNumericFencingCountersOnly() {

        for (Object value : List.of(
                1,
                7L,
                "opaque-value",
                1.5,
                -1L,
                0L
        )) {

            var audit = draft();

            audit.setMetadata(
                    Map.of(
                            "fencingToken", value,
                            "attemptNumber", 2
                    )
            );

            AuditMetadataSanitizer.sanitize(audit);

            Object expected =
                    value.equals(1) || value.equals(7L)
                            ? value
                            : REDACTED;

            assertEquals(
                    expected,
                    audit.getMetadata().get("fencingToken")
            );

            assertEquals(
                    2,
                    audit.getMetadata().get("attemptNumber")
            );
        }
    }

    @Test
    void shouldRedactCredentialsEmbeddedInFreeText() {

        for (String text : List.of(
                "password=synthetic-value",
                "Bearer synthetic-value",
                "Basic dGVzdDp0ZXN0",
                "eyJtest.eyJtest.signature",
                "postgresql://test:test@example.invalid/db",
                "jdbc:postgresql://localhost/test",
                "$2b$12$synthetic-hash",
                "-----BEGIN PRIVATE KEY-----",
                "ghp_synthetictestvalue123",
                "client.secret=synthetic-value"
        )) {

            var audit = draft();

            audit.setDescription(text);
            audit.setUserAgent(text);

            audit.setMetadata(
                    Map.of("detail", text)
            );

            AuditMetadataSanitizer.sanitize(audit);

            assertEquals(REDACTED, audit.getDescription());
            assertEquals(REDACTED, audit.getUserAgent());

            assertEquals(
                    REDACTED,
                    audit.getMetadata().get("detail")
            );
        }
    }

    @Test
    void shouldDetectObfuscatedCredentialMarkers() {

        for (String text : List.of(
                "pass\u200Bword=synthetic-value",
                "\uFF50\uFF41\uFF53\uFF53"
                        + "\uFF57\uFF4F\uFF52\uFF44"
                        + "=synthetic-value",
                "to\u0009ken=synthetic-value"
        )) {

            var audit = draft();

            audit.setDescription(text);

            AuditMetadataSanitizer.sanitize(audit);

            assertEquals(
                    REDACTED,
                    audit.getDescription()
            );
        }
    }

    @Test
    void shouldOmitSuspiciousKeysWithoutRetainingTheirContents() {

        var audit = draft();

        audit.setMetadata(
                Map.of(
                        "password=hidden-value", "value",
                        "secretHiddenValue", "value",
                        "unsafe key", "value",
                        "password", "synthetic-hidden",
                        "jobId", 17L,
                        "errorCode", "TIMEOUT"
                )
        );

        AuditMetadataSanitizer.sanitize(audit);

        assertEquals(
                Map.of(
                        "password", REDACTED,
                        "jobId", 17L,
                        "errorCode", "TIMEOUT"
                ),
                audit.getMetadata()
        );
    }

    @Test
    void shouldPreserveNullsAndSafeAuditIdentity() {

        var audit = draft();

        var id = audit.getAuditId();
        var resource = audit.getResourceId();
        var correlation = audit.getCorrelationId();
        var occurred = audit.getOccurredAt();

        var metadata = new LinkedHashMap<String, Object>();

        metadata.put("completedAt", null);
        metadata.put("password", null);
        metadata.put("jobId", 15L);
        metadata.put("status", "RUNNING");

        audit.setPreviousState(null);
        audit.setNewState(Map.of("enabled", true));
        audit.setMetadata(metadata);

        assertSame(
                audit,
                AuditMetadataSanitizer.sanitize(audit)
        );

        assertEquals(id, audit.getAuditId());
        assertEquals(resource, audit.getResourceId());
        assertEquals(correlation, audit.getCorrelationId());
        assertEquals(occurred, audit.getOccurredAt());

        assertEquals("user:42", audit.getActorIdentifier());
        assertEquals(42L, audit.getActorUserId());

        assertEquals(
                "EXECUTION_CANCELLED",
                audit.getAction()
        );

        assertEquals(
                AuditOutcome.SUCCESS,
                audit.getOutcome()
        );

        assertEquals(
                "Authorized execution cancellation",
                audit.getDescription()
        );

        assertNull(audit.getPreviousState());

        assertEquals(
                Map.of("enabled", true),
                audit.getNewState()
        );

        assertEquals(metadata, audit.getMetadata());
    }

    @Test
    void shouldRejectInvalidOriginalDataBeforeRedaction() {

        var invalid = draft();

        invalid.setMetadata(
                Map.of("password", new Object())
        );

        var error = assertThrows(
                IllegalArgumentException.class,

                () -> AuditMetadataSanitizer
                        .sanitize(invalid)
        );

        assertEquals(
                "Invalid audit field: metadata",
                error.getMessage()
        );

        var nonFinite = draft();

        nonFinite.setMetadata(
                Map.of("payload", Double.NaN)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> AuditMetadataSanitizer
                        .sanitize(nonFinite)
        );

        var oversized = draft();

        oversized.setMetadata(
                Map.of(
                        "password",
                        "x".repeat(16384)
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> AuditMetadataSanitizer
                        .sanitize(oversized)
        );
    }

    @Test
    @SuppressWarnings("unchecked")
    void shouldProduceIndependentImmutableAndIdempotentSnapshots() {

        var audit = draft();

        var items = new ArrayList<Object>();

        items.add("RUNNING");
        items.add("password=synthetic-value");

        var nested = new LinkedHashMap<String, Object>();

        nested.put("statuses", items);

        audit.setMetadata(
                Map.of("execution", nested)
        );

        AuditMetadataSanitizer.sanitize(audit);

        var snapshot = audit.getMetadata();

        items.add("FAILED");
        nested.put("later", true);

        var stored = (Map<String, Object>)
                snapshot.get("execution");

        assertEquals(
                List.of("RUNNING", REDACTED),
                stored.get("statuses")
        );

        assertFalse(stored.containsKey("later"));

        assertThrows(
                UnsupportedOperationException.class,

                () -> stored.put("later", true)
        );

        assertThrows(
                UnsupportedOperationException.class,

                () -> ((List<Object>)
                        stored.get("statuses")).add("FAILED")
        );

        AuditMetadataSanitizer.sanitize(audit);

        assertEquals(snapshot, audit.getMetadata());
    }

    @Test
    void shouldOmitOversizedFreeTextAndNormalizeControlCharacters() {

        var audit = draft();

        audit.setMetadata(
                Map.of(
                        "detail", "x".repeat(8500),
                        "status", "RUNNING"
                )
        );

        audit.setDescription(
                "Execution\ncompleted"
        );

        AuditMetadataSanitizer.sanitize(audit);

        assertEquals(
                ExecutionLogSanitizer.OMITTED_TEXT,
                audit.getMetadata().get("detail")
        );

        assertEquals(
                "RUNNING",
                audit.getMetadata().get("status")
        );

        assertEquals(
                "Execution completed",
                audit.getDescription()
        );
    }
}
