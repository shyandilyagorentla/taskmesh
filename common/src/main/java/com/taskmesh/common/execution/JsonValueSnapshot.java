package com.taskmesh.common.execution;

import java.math.BigDecimal;
import java.math.BigInteger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class JsonValueSnapshot {

    private static final int MAX_DEPTH = 64;

    private JsonValueSnapshot() {
    }

    public static Map<String, Object> copyObject(
            Map<String, Object> source
    ) {

        return copyMap(
                Objects.requireNonNull(source),
                0
        );
    }

    private static Map<String, Object> copyMap(
            Map<?, ?> source,
            int depth
    ) {

        validateDepth(depth);

        Map<String, Object> result =
                new LinkedHashMap<>();

        for (var entry : source.entrySet()) {

            if (!(entry.getKey() instanceof String key)) {

                throw new IllegalArgumentException(
                        "JSON object keys must be strings"
                );
            }

            result.put(
                    key,
                    copyValue(
                            entry.getValue(),
                            depth + 1
                    )
            );
        }

        return Collections.unmodifiableMap(result);
    }

    private static Object copyValue(
            Object value,
            int depth
    ) {

        validateDepth(depth);

        if (value == null
                || value instanceof String
                || value instanceof Boolean
                || value instanceof Byte
                || value instanceof Short
                || value instanceof Integer
                || value instanceof Long
                || value instanceof BigInteger
                || value instanceof BigDecimal) {

            return value;
        }

        if (value instanceof Double number) {

            if (!Double.isFinite(number)) {

                throw new IllegalArgumentException(
                        "Non-finite JSON number"
                );
            }

            return number;
        }

        if (value instanceof Float number) {

            if (!Float.isFinite(number)) {

                throw new IllegalArgumentException(
                        "Non-finite JSON number"
                );
            }

            return number;
        }

        if (value instanceof Map<?, ?> map) {

            return copyMap(map, depth);
        }

        if (value instanceof List<?> list) {

            List<Object> result = new ArrayList<>();

            for (Object item : list) {

                result.add(
                        copyValue(item, depth + 1)
                );
            }

            return Collections.unmodifiableList(result);
        }

        throw new IllegalArgumentException(
                "Unsupported JSON value type"
        );
    }

    private static void validateDepth(int depth) {

        if (depth > MAX_DEPTH) {

            throw new IllegalArgumentException(
                    "JSON nesting limit exceeded"
            );
        }
    }
}
