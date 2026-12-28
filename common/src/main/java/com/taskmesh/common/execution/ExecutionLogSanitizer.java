package com.taskmesh.common.execution;

import com.taskmesh.common.domain.ExecutionEngine;
import com.taskmesh.common.domain.LogLevel;

import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import java.util.regex.Pattern;

/**
 * Conservative sanitization for execution diagnostics.
 *
 * Callers must avoid logging raw job payloads,
 * authentication credentials, request headers,
 * configuration values and arbitrary exception details.
 *
 * Pattern-based redaction is defense in depth,
 * not a guarantee that every possible secret
 * can be recognized.
 */
public final class ExecutionLogSanitizer {

    public static final String REDACTED =
            "[REDACTED]";

    public static final String OMITTED_TEXT =
            "[omitted: text limit exceeded]";

    public static final String EMPTY_MESSAGE =
            "[no diagnostic message]";

    public static final String OMITTED_VALUE =
            "[omitted: unsupported value]";

    public static final String SAFE_SOURCE =
            "execution";

    public static final int MAX_CONTEXT_DEPTH = 6;

    public static final int MAX_CONTEXT_NODES = 128;

    public static final int MAX_CONTAINER_ENTRIES = 64;

    public static final int MAX_CONTEXT_STRING_LENGTH = 512;

    /*
     * Leave additional space below the database's
     * 16 KiB limit for JSONB canonicalization.
     *
     * The backend persistence boundary remains
     * responsible for enforcing the exact DB limit.
     */
    public static final int MAX_SANITIZED_CONTEXT_BYTES =
            8192;

    private static final JsonMapper MAPPER =
            JsonMapper.builder().build();

    private static final Pattern SOURCE_PATTERN =
            Pattern.compile(
                    "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
            );

    private static final Pattern KEY_PATTERN =
            Pattern.compile(
                    "[A-Za-z0-9][A-Za-z0-9._-]{0,63}"
            );

    /*
     * Deliberately conservative matching.
     *
     * A recognized credential marker causes the entire
     * text field to be redacted rather than attempting
     * to determine where a secret value ends.
     */
    private static final Pattern SENSITIVE_TEXT =
            Pattern.compile(

                    "(?i)(?:"

                    + "password|passwd|secret|token"

                    + "|authorization|credential"

                    + "|api[ _-]?key"

                    + "|access[ _-]?key"

                    + "|private[ _-]?key"

                    + "|cookie"

                    + "|session[ _-]?id"

                    + "|connection[ _-]?string"

                    + "|database[ _-]?url"

                    + "|jdbc[ _-]?url"

                    + "|\\bpwd\\b"

                    + "|\\bbearer\\b"

                    + "|\\bbasic\\s+[A-Za-z0-9+/=_-]+"

                    + "|eyJ[A-Za-z0-9_-]+"
                    + "\\.[A-Za-z0-9_-]+"
                    + "\\.[A-Za-z0-9_-]+"

                    + "|://[^\\s/@]+:[^\\s/@]+@"

                    + ")"
            );

    private static final List<String> SENSITIVE_KEYS =
            List.of(

                    "password",

                    "passwd",

                    "pwd",

                    "secret",

                    "token",

                    "authorization",

                    "credential",

                    "apikey",

                    "accesskey",

                    "privatekey",

                    "cookie",

                    "sessionid",

                    "connectionstring",

                    "databaseurl",

                    "jdbcurl"
            );

    private ExecutionLogSanitizer() {
    }

    public static StructuredExecutionLog create(

            UUID executionId,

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

                sanitizeSource(source),

                sanitizeMessage(message),

                sanitizeContext(context),

                loggedAt
        );
    }

    public static String sanitizeSource(String source) {

        if (source == null

                || source.length()
                    > StructuredExecutionLog.MAX_SOURCE_LENGTH

                || !SOURCE_PATTERN.matcher(source).matches()

                || containsSensitiveText(source)) {

            return SAFE_SOURCE;
        }

        return source;
    }

    public static String sanitizeMessage(String message) {

        return sanitizeText(

                message,

                StructuredExecutionLog.MAX_MESSAGE_LENGTH
        );
    }

    private static String sanitizeText(
            String input,
            int maxLength
    ) {

        if (input == null) {

            return EMPTY_MESSAGE;
        }

        /*
         * Bound processing before regular-expression
         * matching or string allocation.
         *
         * Never return a prefix of oversized text.
         */
        if (input.length() > maxLength) {

            return OMITTED_TEXT;
        }

        String normalized = normalizeText(
                input,
                false
        ).strip();

        /*
         * Detect markers even when a control character
         * has been inserted within a credential name.
         */
        String compact = normalizeText(
                input,
                true
        );

        if (containsSensitiveText(input)

                || containsSensitiveText(normalized)

                || containsSensitiveText(compact)) {

            return REDACTED;
        }

        if (normalized.isBlank()) {

            return EMPTY_MESSAGE;
        }

        return normalized;
    }

    private static String normalizeText(
            String input,
            boolean removeControls
    ) {

        StringBuilder result =
                new StringBuilder(input.length());

        input.codePoints().forEach(
                codePoint -> {

                    int type =
                            Character.getType(codePoint);

                    boolean control =

                            Character.isISOControl(
                                    codePoint
                            )

                            || type == Character.FORMAT

                            || type == Character.SURROGATE

                            || type == Character.LINE_SEPARATOR

                            || type == Character.PARAGRAPH_SEPARATOR;

                    if (control) {

                        if (!removeControls) {

                            result.append(' ');
                        }

                    } else {

                        result.appendCodePoint(
                                codePoint
                        );
                    }
                }
        );

        return result.toString();
    }

    private static boolean containsSensitiveText(
            String value
    ) {

        return SENSITIVE_TEXT.matcher(value).find();
    }

    private static boolean sensitiveKey(String key) {

        String normalized = key
                .toLowerCase(Locale.ROOT)
                .replaceAll("[^a-z0-9]", "");

        return SENSITIVE_KEYS.stream()
                .anyMatch(normalized::contains);
    }

    public static Map<String, Object> sanitizeContext(
            Map<String, Object> context
    ) {

        if (context == null || context.isEmpty()) {

            return Map.of();
        }

        try {

            Map<String, Object> sanitized =
                    sanitizeMap(

                            context,

                            0,

                            new Budget()
                    );

            Map<String, Object> snapshot =
                    JsonValueSnapshot.copyObject(
                            sanitized
                    );

            byte[] serialized =
                    MAPPER.writeValueAsString(snapshot)
                            .getBytes(
                                    StandardCharsets.UTF_8
                            );

            if (serialized.length
                    > MAX_SANITIZED_CONTEXT_BYTES) {

                return omittedContext();
            }

            return snapshot;

        } catch (RuntimeException exception) {

            /*
             * Do not expose original context or
             * exception details in the fallback.
             */
            return omittedContext();
        }
    }

    private static Map<String, Object> sanitizeMap(

            Map<?, ?> input,

            int depth,

            Budget budget

    ) {

        budget.checkDepth(depth);

        budget.consume();

        if (input.size() > MAX_CONTAINER_ENTRIES) {

            throw new LimitExceeded();
        }

        Map<String, Object> result =
                new LinkedHashMap<>();

        for (var entry : input.entrySet()) {

            budget.consume();

            if (!(entry.getKey() instanceof String key)

                    || key.length() > 64

                    || !KEY_PATTERN.matcher(key).matches()) {

                /*
                 * Invalid keys are discarded rather
                 * than converted using toString().
                 */
                continue;
            }

            if (sensitiveKey(key)) {

                result.put(
                        key,
                        REDACTED
                );

                continue;
            }

            result.put(

                    key,

                    sanitizeValue(

                            entry.getValue(),

                            depth + 1,

                            budget
                    )
            );
        }

        return result;
    }

    private static Object sanitizeValue(

            Object value,

            int depth,

            Budget budget

    ) {

        budget.checkDepth(depth);

        if (value instanceof Map<?, ?> map) {

            return sanitizeMap(
                    map,
                    depth,
                    budget
            );
        }

        budget.consume();

        if (value == null) {

            return null;
        }

        if (value instanceof List<?> list) {

            if (list.size()
                    > MAX_CONTAINER_ENTRIES) {

                throw new LimitExceeded();
            }

            List<Object> result =
                    new ArrayList<>(list.size());

            for (Object item : list) {

                result.add(
                        sanitizeValue(

                                item,

                                depth + 1,

                                budget
                        )
                );
            }

            return result;
        }

        if (value instanceof String text) {

            return sanitizeText(

                    text,

                    MAX_CONTEXT_STRING_LENGTH
            );
        }

        if (value instanceof Boolean

                || value instanceof Integer

                || value instanceof Long) {

            return value;
        }

        if (value instanceof Byte number) {

            return number.intValue();
        }

        if (value instanceof Short number) {

            return number.intValue();
        }

        if (value instanceof Double number) {

            return sanitizeDecimal(number);
        }

        if (value instanceof Float number) {

            return sanitizeDecimal(
                    number.doubleValue()
            );
        }

        /*
         * Never call an arbitrary object's toString().
         * Unsupported values might contain secrets,
         * cyclic references or unbounded output.
         */
        return OMITTED_VALUE;
    }

    private static Object sanitizeDecimal(double value) {

        double magnitude = Math.abs(value);

        /*
         * Bound numeric magnitude and exponent so
         * database JSONB conversion cannot expand a
         * compact numeric representation indefinitely.
         */
        if (!Double.isFinite(value)

                || magnitude > 1_000_000_000_000.0

                || magnitude != 0.0
                    && magnitude < 0.000000001) {

            return OMITTED_VALUE;
        }

        return value;
    }

    private static Map<String, Object> omittedContext() {

        return Map.of(

                "omitted",

                "context limit exceeded or invalid"
        );
    }

    private static final class Budget {

        private int remaining = MAX_CONTEXT_NODES;

        private void consume() {

            if (--remaining < 0) {

                throw new LimitExceeded();
            }
        }

        private void checkDepth(int depth) {

            if (depth > MAX_CONTEXT_DEPTH) {

                throw new LimitExceeded();
            }
        }
    }

    private static final class LimitExceeded
            extends RuntimeException {
    }
}
