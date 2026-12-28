package com.taskmesh.backend.audit;

import com.taskmesh.backend.entity.AuditLog;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class AuditWriteContractTest {

    private static final Instant OCCURRED =
            Instant.parse("2026-12-27T12:00:00Z");

    private AuditLog valid() {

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

        audit.setOccurredAt(OCCURRED);

        return audit;
    }

    @Test
    void shouldPreserveValidAuditIdentityAndFields() {

        var draft = valid();

        UUID auditId = draft.getAuditId();

        UUID correlation = UUID.randomUUID();

        draft.setCorrelationId(correlation);

        draft.setDescription(
                "Authorized execution cancellation"
        );

        draft.setMetadata(Map.of("jobId", 15L));

        var prepared = AuditWriteContract.prepare(draft);

        assertSame(draft, prepared);

        assertEquals(auditId, prepared.getAuditId());

        assertEquals(correlation, prepared.getCorrelationId());

        assertEquals(OCCURRED, prepared.getOccurredAt());

        assertEquals("EXECUTION_CANCELLED", prepared.getAction());

        assertEquals("EXECUTION", prepared.getResourceType());

        assertEquals(42L, prepared.getActorUserId());

        assertEquals(
                AuditOutcome.SUCCESS,
                prepared.getOutcome()
        );

        assertEquals(
                Map.of("jobId", 15L),
                prepared.getMetadata()
        );

        assertNull(prepared.getId());
    }

    @Test
    void shouldAcceptAllSupportedNonUserActorTypes() {

        for (var type : List.of(

                AuditActorType.SYSTEM,

                AuditActorType.WORKER,

                AuditActorType.ANONYMOUS

        )) {

            var draft = valid();

            draft.setActorType(type);

            draft.setActorUserId(null);

            draft.setActorIdentifier(
                    type.name().toLowerCase(
                            java.util.Locale.ROOT
                    )
            );

            assertSame(
                    draft,
                    AuditWriteContract.prepare(draft)
            );

            assertNull(draft.getActorUserId());

            assertEquals(type, draft.getActorType());
        }
    }

    @Test
    void shouldRejectInconsistentActorIdentity() {

        for (Long id : new Long[]{null, 0L, -1L}) {

            var draft = valid();

            draft.setActorUserId(id);

            assertThrows(

                    IllegalArgumentException.class,

                    () -> AuditWriteContract.prepare(draft)
            );
        }

        for (var type : List.of(

                AuditActorType.SYSTEM,

                AuditActorType.WORKER,

                AuditActorType.ANONYMOUS

        )) {

            var draft = valid();

            draft.setActorType(type);

            assertThrows(

                    IllegalArgumentException.class,

                    () -> AuditWriteContract.prepare(draft)
            );
        }

        var missing = valid();

        missing.setActorType(null);

        assertThrows(

                IllegalArgumentException.class,

                () -> AuditWriteContract.prepare(missing)
        );
    }

    @Test
    void shouldRejectMissingRequiredAuditFields() {

        assertThrows(

                IllegalArgumentException.class,

                () -> AuditWriteContract.prepare(null)
        );

        for (String value : new String[]{null, "", "   "}) {

            var actor = valid();

            actor.setActorIdentifier(value);

            assertThrows(

                    IllegalArgumentException.class,

                    () -> AuditWriteContract.prepare(actor)
            );

            var action = valid();

            action.setAction(value);

            assertThrows(

                    IllegalArgumentException.class,

                    () -> AuditWriteContract.prepare(action)
            );

            var resource = valid();

            resource.setResourceType(value);

            assertThrows(

                    IllegalArgumentException.class,

                    () -> AuditWriteContract.prepare(resource)
            );
        }

        var outcome = valid();

        outcome.setOutcome(null);

        assertThrows(

                IllegalArgumentException.class,

                () -> AuditWriteContract.prepare(outcome)
        );
    }

    @Test
    void shouldEnforceSchemaCharacterLimits() {

        var draft = valid();

        draft.setActorIdentifier("a".repeat(150));

        draft.setAction("A".repeat(100));

        draft.setResourceType("R".repeat(100));

        draft.setResourceId("i".repeat(150));

        draft.setDescription("d".repeat(2000));

        draft.setUserAgent("u".repeat(1000));

        assertDoesNotThrow(
                () -> AuditWriteContract.prepare(draft)
        );

        var actor = valid();

        actor.setActorIdentifier("a".repeat(151));

        var action = valid();

        action.setAction("A".repeat(101));

        var resource = valid();

        resource.setResourceType("R".repeat(101));

        var resourceId = valid();

        resourceId.setResourceId("i".repeat(151));

        var description = valid();

        description.setDescription("d".repeat(2001));

        var agent = valid();

        agent.setUserAgent("u".repeat(1001));

        for (var invalid : List.of(

                actor, action, resource,

                resourceId, description, agent

        )) {

            assertThrows(

                    IllegalArgumentException.class,

                    () -> AuditWriteContract.prepare(invalid)
            );
        }

        var unicode = valid();

        unicode.setDescription(
                "\uD83D\uDE80".repeat(2000)
        );

        assertDoesNotThrow(
                () -> AuditWriteContract.prepare(unicode)
        );
    }

    @Test
    @SuppressWarnings("unchecked")
    void shouldSnapshotNestedStateAndMetadataIndependently() {

        var items = new ArrayList<Object>();

        items.add("RUNNING");

        var nested = new LinkedHashMap<String, Object>();

        nested.put("statuses", items);

        nested.put("version", 1);

        var root = new LinkedHashMap<String, Object>();

        root.put("execution", nested);

        var draft = valid();

        draft.setPreviousState(root);

        draft.setNewState(root);

        draft.setMetadata(root);

        AuditWriteContract.prepare(draft);

        items.add("CANCELLED");

        nested.put("version", 2);

        root.put("later", true);

        for (var snapshot : List.of(

                draft.getPreviousState(),

                draft.getNewState(),

                draft.getMetadata()

        )) {

            var actual = (Map<String, Object>)
                    snapshot.get("execution");

            assertEquals(1, actual.get("version"));

            assertEquals(

                    List.of("RUNNING"),

                    actual.get("statuses")
            );

            assertFalse(snapshot.containsKey("later"));

            assertThrows(

                    UnsupportedOperationException.class,

                    () -> actual.put("version", 3)
            );

            assertThrows(

                    UnsupportedOperationException.class,

                    () -> ((List<Object>)
                            actual.get("statuses")).add("FAILED")
            );
        }

        assertNotSame(

                draft.getPreviousState(),

                draft.getNewState()
        );
    }

    @Test
    void shouldPreserveNullableStateAndEmptyMetadataSemantics() {

        var draft = valid();

        draft.setPreviousState(null);

        draft.setNewState(null);

        draft.setMetadata(null);

        AuditWriteContract.prepare(draft);

        assertNull(draft.getPreviousState());

        assertNull(draft.getNewState());

        assertNotNull(draft.getMetadata());

        assertTrue(draft.getMetadata().isEmpty());

        var explicitNull = new LinkedHashMap<String, Object>();

        explicitNull.put("completedAt", null);

        draft.setNewState(explicitNull);

        AuditWriteContract.prepare(draft);

        assertTrue(
                draft.getNewState().containsKey("completedAt")
        );

        assertNull(
                draft.getNewState().get("completedAt")
        );
    }

    @Test
    void shouldRejectUnsupportedAndNonFiniteJsonValues() {

        for (Object value : List.of(

                new Object(),

                Double.NaN,

                Double.POSITIVE_INFINITY,

                Float.NEGATIVE_INFINITY

        )) {

            var draft = valid();

            draft.setMetadata(Map.of("value", value));

            var error = assertThrows(

                    IllegalArgumentException.class,

                    () -> AuditWriteContract.prepare(draft)
            );

            assertEquals(

                    "Invalid audit field: metadata",

                    error.getMessage()
            );
        }
    }

    @Test
    void shouldRejectOversizedStateAndMetadata() {

        var metadata = valid();

        metadata.setMetadata(
                Map.of("value", "m".repeat(16384))
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> AuditWriteContract.prepare(metadata)
        );

        var previous = valid();

        previous.setPreviousState(
                Map.of("value", "p".repeat(65536))
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> AuditWriteContract.prepare(previous)
        );

        var current = valid();

        current.setNewState(
                Map.of("value", "n".repeat(65536))
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> AuditWriteContract.prepare(current)
        );

        var allowed = valid();

        allowed.setMetadata(
                Map.of("value", "m".repeat(8000))
        );

        allowed.setNewState(
                Map.of("value", "n".repeat(32000))
        );

        assertDoesNotThrow(
                () -> AuditWriteContract.prepare(allowed)
        );
    }

    @Test
    void shouldRejectInvalidUnicodeAndExcessiveJsonDepth() {

        var text = valid();

        text.setDescription("invalid" + (char) 0);

        assertThrows(

                IllegalArgumentException.class,

                () -> AuditWriteContract.prepare(text)
        );

        var malformed = valid();

        malformed.setResourceId(
                String.valueOf((char) 0xD800)
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> AuditWriteContract.prepare(malformed)
        );

        var nested = valid();

        nested.setMetadata(

                Map.of(
                        "items",
                        List.of("invalid" + (char) 0)
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> AuditWriteContract.prepare(nested)
        );

        Map<String, Object> deep = Map.of("value", 1);

        for (int i = 0; i < 70; i++) {

            deep = Map.of("child", deep);
        }

        var excessive = valid();

        excessive.setMetadata(deep);

        assertThrows(

                IllegalArgumentException.class,

                () -> AuditWriteContract.prepare(excessive)
        );
    }

    @Test
    void shouldValidateTimestampAndCorrelationIdentity() {

        for (Instant instant : new Instant[]{

                null,

                Instant.MIN,

                Instant.MAX

        }) {

            var draft = valid();

            draft.setOccurredAt(instant);

            assertThrows(

                    IllegalArgumentException.class,

                    () -> AuditWriteContract.prepare(draft)
            );
        }

        var correlation = valid();

        correlation.setCorrelationId(
                new UUID(0L, 0L)
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> AuditWriteContract.prepare(correlation)
        );

        var optional = valid();

        optional.setCorrelationId(null);

        assertDoesNotThrow(

                () -> AuditWriteContract.prepare(optional)
        );

        var precise = valid();

        precise.setOccurredAt(OCCURRED.plusNanos(123));

        AuditWriteContract.prepare(precise);

        assertEquals(

                OCCURRED.plusNanos(123),

                precise.getOccurredAt()
        );
    }

    @Test
    void shouldAvoidPartialDraftMutationWhenValidationFails() {

        var nested = new LinkedHashMap<String, Object>();

        nested.put("status", "RUNNING");

        var draft = valid();

        draft.setPreviousState(
                Map.of("execution", nested)
        );

        draft.setMetadata(
                Map.of("invalid", new Object())
        );

        var before = draft.getPreviousState();

        UUID auditId = draft.getAuditId();

        assertThrows(

                IllegalArgumentException.class,

                () -> AuditWriteContract.prepare(draft)
        );

        assertSame(before, draft.getPreviousState());

        assertSame(

                nested,

                draft.getPreviousState().get("execution")
        );

        assertEquals(auditId, draft.getAuditId());

        assertEquals(OCCURRED, draft.getOccurredAt());
    }
}
