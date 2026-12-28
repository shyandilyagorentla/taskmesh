package com.taskmesh.backend.audit;

import com.taskmesh.backend.entity.AuditLog;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.execution.JsonValueSnapshot;

import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Structural validation and defensive snapshot boundary
 * for newly constructed internal audit records.
 *
 * This contract does not authorize operations, persist
 * records, redact metadata, or create transactions.
 *
 * Producers remain responsible for supplying trusted
 * actor identities and operation-specific safe fields.
 */
public final class AuditWriteContract {

    public static final int MAX_ACTOR_IDENTIFIER = 150;

    public static final int MAX_ACTION = 100;

    public static final int MAX_RESOURCE_TYPE = 100;

    public static final int MAX_RESOURCE_ID = 150;

    public static final int MAX_DESCRIPTION = 2000;

    public static final int MAX_USER_AGENT = 1000;

    public static final int MAX_METADATA_BYTES = 16384;

    public static final int MAX_STATE_BYTES = 65536;

    private static final Instant MIN_TIMESTAMP =
            Instant.parse("0001-01-01T00:00:00Z");

    private static final Instant MAX_TIMESTAMP =
            Instant.parse("9999-12-31T23:59:59.999999999Z");

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    private static final JsonMapper MAPPER =
            JsonMapper.builder().build();

    private AuditWriteContract() {}

    /**
     * Validate a new audit draft and replace its JSON
     * fields with independent, recursively copied values.
     *
     * Existing identity and timestamp fields are preserved.
     * No fields are changed if validation fails.
     *
     * The caller must not mutate the prepared draft
     * concurrently or reuse it for another append.
     */
    public static AuditLog prepare(AuditLog draft) {

        if (draft == null) {

            throw invalid("audit");
        }

        if (draft.getId() != null) {

            throw invalid("persistedAudit");
        }

        if (draft.getAuditId() == null
                || NIL_UUID.equals(draft.getAuditId())) {

            throw invalid("auditId");
        }

        validateActor(draft);

        validateText(
                "actorIdentifier",
                draft.getActorIdentifier(),
                MAX_ACTOR_IDENTIFIER,
                true
        );

        validateText(
                "action",
                draft.getAction(),
                MAX_ACTION,
                true
        );

        validateText(
                "resourceType",
                draft.getResourceType(),
                MAX_RESOURCE_TYPE,
                true
        );

        validateText(
                "resourceId",
                draft.getResourceId(),
                MAX_RESOURCE_ID,
                false
        );

        validateText(
                "description",
                draft.getDescription(),
                MAX_DESCRIPTION,
                false
        );

        validateText(
                "userAgent",
                draft.getUserAgent(),
                MAX_USER_AGENT,
                false
        );

        if (draft.getOutcome() == null) {

            throw invalid("outcome");
        }

        if (NIL_UUID.equals(draft.getCorrelationId())) {

            throw invalid("correlationId");
        }

        Instant occurred = draft.getOccurredAt();

        if (occurred == null
                || occurred.isBefore(MIN_TIMESTAMP)
                || occurred.isAfter(MAX_TIMESTAMP)) {

            throw invalid("occurredAt");
        }

        Map<String, Object> previous = snapshot(

                "previousState",

                draft.getPreviousState(),

                MAX_STATE_BYTES,

                true
        );

        Map<String, Object> current = snapshot(

                "newState",

                draft.getNewState(),

                MAX_STATE_BYTES,

                true
        );

        Map<String, Object> metadata = snapshot(

                "metadata",

                draft.getMetadata(),

                MAX_METADATA_BYTES,

                false
        );

        /*
         * Apply snapshots only after every field has
         * passed validation.
         */
        draft.setPreviousState(previous);

        draft.setNewState(current);

        draft.setMetadata(metadata);

        return draft;
    }

    private static void validateActor(AuditLog draft) {

        AuditActorType type = draft.getActorType();

        Long userId = draft.getActorUserId();

        if (type == null) {

            throw invalid("actorType");
        }

        if (type == AuditActorType.USER) {

            if (userId == null || userId <= 0) {

                throw invalid("actorUserId");
            }

        } else if (userId != null) {

            throw invalid("actorUserId");
        }
    }

    private static void validateText(

            String field,

            String value,

            int maximum,

            boolean required

    ) {

        if (value == null) {

            if (required) {

                throw invalid(field);
            }

            return;
        }

        if (required && value.isBlank()) {

            throw invalid(field);
        }

        /*
         * PostgreSQL VARCHAR limits count characters,
         * not UTF-16 code units.
         */
        if (value.codePointCount(0, value.length())
                > maximum) {

            throw invalid(field);
        }

        validateCharacters(field, value);
    }

    private static void validateCharacters(

            String field,

            String value

    ) {

        if (value.codePoints().anyMatch(

                point -> point == 0

                        || point >= 0xD800
                            && point <= 0xDFFF

        )) {

            throw invalid(field);
        }
    }

    private static Map<String, Object> snapshot(

            String field,

            Map<String, Object> source,

            int maximumBytes,

            boolean nullable

    ) {

        if (source == null) {

            return nullable
                    ? null
                    : Map.of();
        }

        try {

            var copy = JsonValueSnapshot.copyObject(source);

            validateJsonCharacters(field, copy);

            byte[] encoded = MAPPER.writeValueAsBytes(copy);

            if (encoded.length > maximumBytes) {

                throw invalid(field);
            }

            /*
             * The database remains authoritative for
             * the canonical JSONB size constraint.
             */
            return copy;

        } catch (RuntimeException exception) {

            /*
             * Do not expose raw state or metadata through
             * serialization exception messages.
             */
            throw invalid(field);
        }
    }

    private static void validateJsonCharacters(

            String field,

            Object value

    ) {

        if (value instanceof String text) {

            validateCharacters(field, text);

        } else if (value instanceof Map<?, ?> map) {

            for (var entry : map.entrySet()) {

                validateCharacters(
                        field,
                        (String) entry.getKey()
                );

                validateJsonCharacters(
                        field,
                        entry.getValue()
                );
            }

        } else if (value instanceof List<?> list) {

            for (Object item : list) {

                validateJsonCharacters(field, item);
            }
        }
    }

    private static IllegalArgumentException invalid(
            String field
    ) {

        return new IllegalArgumentException(
                "Invalid audit field: " + field
        );
    }
}
