package com.taskmesh.common.execution;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class JsonSnapshotBoundaryTest {

    private static Map<String, Object> nested(int depth) {
        Map<String, Object> value = Map.of("leaf", true);

        for (int index = 0; index < depth; index++) {
            value = Map.of("nested", value);
        }

        return value;
    }

    @Test
    void shouldEnforceExactMaximumNestingDepth() {
        assertDoesNotThrow(
                () -> JsonValueSnapshot.copyObject(nested(63))
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> JsonValueSnapshot.copyObject(nested(64))
        );
    }

    @Test
    void shouldRejectCyclicPayloadWithoutUnboundedRecursion() {
        Map<String, Object> payload = new LinkedHashMap<>();

        payload.put("self", payload);

        assertThrows(
                IllegalArgumentException.class,
                () -> JsonValueSnapshot.copyObject(payload)
        );
    }

    @Test
    void shouldRejectNonFiniteFloatingPointValues() {
        for (Number invalid : List.of(
                Double.NaN,
                Double.POSITIVE_INFINITY,
                Double.NEGATIVE_INFINITY,
                Float.NaN,
                Float.POSITIVE_INFINITY,
                Float.NEGATIVE_INFINITY
        )) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> JsonValueSnapshot.copyObject(
                            Map.of("value", invalid)
                    )
            );
        }

        assertEquals(
                Map.of("double", 1.25d, "float", 2.5f),
                JsonValueSnapshot.copyObject(
                        Map.of("double", 1.25d, "float", 2.5f)
                )
        );
    }

    @Test
    void shouldRejectNonStringNestedObjectKeys() {
        assertThrows(
                IllegalArgumentException.class,
                () -> JsonValueSnapshot.copyObject(
                        Map.of("nested", Map.of(123, "invalid"))
                )
        );
    }

    @Test
    void shouldPreserveNullValuesAndDetachNestedCollections() {
        List<Object> values = new ArrayList<>();

        values.add(null);
        values.add(7);

        Map<String, Object> child = new LinkedHashMap<>();

        child.put("values", values);
        child.put("nullable", null);

        Map<String, Object> original = new LinkedHashMap<>();

        original.put("child", child);

        var snapshot = JsonValueSnapshot.copyObject(original);

        values.clear();
        child.clear();
        original.clear();

        var frozenChild = (Map<?, ?>) snapshot.get("child");
        var frozenValues = (List<?>) frozenChild.get("values");

        assertTrue(frozenChild.containsKey("nullable"));
        assertNull(frozenChild.get("nullable"));

        assertEquals(2, frozenValues.size());
        assertNull(frozenValues.getFirst());
        assertEquals(7, frozenValues.get(1));

        assertThrows(
                UnsupportedOperationException.class,
                frozenValues::clear
        );

        assertThrows(
                UnsupportedOperationException.class,
                frozenChild::clear
        );

        assertThrows(
                UnsupportedOperationException.class,
                snapshot::clear
        );
    }
}
