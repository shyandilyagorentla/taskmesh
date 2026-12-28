package com.taskmesh.backend.audit;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.common.execution.ExecutionLogSanitizer;

import java.text.Normalizer;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import java.util.regex.Pattern;

/**
 * Defense-in-depth sanitization for internal audit records.
 *
 * Structural validation always precedes sanitization.
 * Invalid values must not become valid merely because
 * they occur under a sensitive key.
 *
 * This policy does not replace producer-level data
 * minimization and cannot recognize every unlabeled secret.
 */
public final class AuditMetadataSanitizer {

    public static final String REDACTED =
            ExecutionLogSanitizer.REDACTED;

    private static final Pattern SAFE_KEY =
            Pattern.compile(
                    "[A-Za-z0-9][A-Za-z0-9_.-]{0,127}"
            );

    /*
     * Recognized field labels may be preserved, but their
     * contents must never be retained.
     *
     * Normalize case and separators before classification.
     */
    private static final Set<String> SENSITIVE_FIELDS =
            Set.of(
                    "password",
                    "passwordhash",
                    "passwd",
                    "pwd",
                    "dbpassword",
                    "databasepassword",
                    "currentpassword",
                    "oldpassword",
                    "newpassword",
                    "confirmpassword",

                    "secret",
                    "secretkey",
                    "clientsecret",
                    "sharedsecret",
                    "workersecret",

                    "credential",
                    "credentials",
                    "authorization",
                    "authorizationheader",

                    "token",
                    "accesstoken",
                    "refreshtoken",
                    "authtoken",
                    "bearertoken",
                    "idtoken",
                    "jwttoken",
                    "jwt",
                    "sessiontoken",
                    "sessionid",

                    "apikey",
                    "accesskey",
                    "privatekey",
                    "clientkey",
                    "cookie",
                    "cookies",
                    "setcookie",

                    "connectionstring",
                    "databaseurl",
                    "jdbcurl"
            );

    /*
     * Data minimization is stronger than attempting
     * to locate credentials inside arbitrary payloads.
     */
    private static final Set<String> RAW_FIELDS =
            Set.of(
                    "payload",
                    "jobpayload",
                    "executionpayload",
                    "inputpayload",
                    "result",
                    "results",
                    "resultpayload",
                    "outputpayload",
                    "rawpayload",
                    "rawresult",

                    "requestbody",
                    "responsebody",
                    "rawrequest",
                    "rawresponse",
                    "headers",
                    "requestheaders",
                    "responseheaders",

                    "errormessage",
                    "errordetail",
                    "errordetails",
                    "exception",
                    "exceptionmessage",
                    "exceptiondetails",
                    "stacktrace",

                    "environment",
                    "env",
                    "configuration",
                    "config"
            );

    private static final List<String> SENSITIVE_FRAGMENTS =
            List.of(
                    "password",
                    "passwd",
                    "secret",
                    "credential",
                    "token",
                    "authorization",
                    "apikey",
                    "accesskey",
                    "privatekey",
                    "cookie",
                    "sessionid",
                    "connectionstring",
                    "databaseurl",
                    "jdbcurl",
                    "payload",
                    "errormessage",
                    "stacktrace"
            );

    /*
     * Additional recognizable credential formats.
     * These are detection heuristics, not an exhaustive
     * catalogue of possible secret representations.
     */
    private static final Pattern EXTRA_SENSITIVE_TEXT =
            Pattern.compile(
                    "(?i)(?:"
                    + "-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----"
                    + "|\\$2[aby]\\$"
                    + "|\\$argon2(?:id|i|d)\\$"
                    + "|\\bjdbc:"
                    + "|\\b(?:sk|ghp|github_pat)[_-]"
                    + "[A-Za-z0-9_-]{12,}"
                    + "|\\b(?:api|access|private|client)"
                    + "[\\s_.-]+(?:key|secret)\\b"
                    + ")"
            );

    private AuditMetadataSanitizer() {}

    /**
     * Validate and sanitize a new internal audit draft.
     *
     * Actor identity, action, resource identity, outcome,
     * correlation and occurrence time remain unchanged.
     *
     * IP addresses are retained for security auditing.
     *
     * The returned draft must be persisted through
     * the centralized transactional writer.
     */
    public static AuditLog sanitize(AuditLog draft) {

        /*
         * The existing contract verifies identity,
         * structure, depth, Unicode and input size.
         */
        AuditLog prepared =
                AuditWriteContract.prepare(draft);

        Map<String, Object> previous =
                sanitizeObject(
                        prepared.getPreviousState()
                );

        Map<String, Object> current =
                sanitizeObject(
                        prepared.getNewState()
                );

        Map<String, Object> metadata =
                sanitizeObject(
                        prepared.getMetadata()
                );

        String description =
                sanitizeText(
                        prepared.getDescription()
                );

        String userAgent =
                sanitizeText(
                        prepared.getUserAgent()
                );

        prepared.setPreviousState(previous);
        prepared.setNewState(current);
        prepared.setMetadata(metadata);

        prepared.setDescription(description);
        prepared.setUserAgent(userAgent);

        /*
         * Redaction can increase the size of short values.
         * Revalidate all output and restore immutable
         * recursive snapshots before returning.
         *
         * PostgreSQL still enforces the authoritative
         * canonical JSONB size limits.
         */
        return AuditWriteContract.prepare(prepared);
    }

    private static Map<String, Object> sanitizeObject(
            Map<?, ?> source
    ) {

        if (source == null) {

            return null;
        }

        Map<String, Object> result =
                new LinkedHashMap<>();

        for (var entry : source.entrySet()) {

            /*
             * The structural contract has already
             * verified that every object key is a String.
             */
            String key = (String) entry.getKey();

            Object value = entry.getValue();

            if (!SAFE_KEY.matcher(key).matches()) {

                // Do not preserve suspicious key text.
                continue;
            }

            String normalized = normalizeKey(key);

            /*
             * A fencing token in TaskMesh is a numeric
             * ownership generation, not a bearer credential.
             *
             * Do not accept arbitrary strings under
             * this explicitly recognized field name.
             */
            if ("fencingtoken".equals(normalized)) {

                result.put(
                        key,
                        value == null
                                || validFencingCounter(value)
                                ? value
                                : REDACTED
                );

                continue;
            }

            if (SENSITIVE_FIELDS.contains(normalized)
                    || RAW_FIELDS.contains(normalized)) {

                result.put(
                        key,
                        value == null
                                ? null
                                : REDACTED
                );

                continue;
            }

            /*
             * Unknown keys containing credential markers
             * might themselves contain secret material.
             * Omit the entire entry instead of preserving
             * its original key alongside a redacted value.
             */
            if (SENSITIVE_FRAGMENTS.stream()
                    .anyMatch(normalized::contains)

                    || REDACTED.equals(sanitizeText(key))) {

                continue;
            }

            result.put(
                    key,
                    sanitizeValue(value)
            );
        }

        return result;
    }

    private static Object sanitizeValue(Object value) {

        if (value instanceof String text) {

            return sanitizeText(text);
        }

        if (value instanceof Map<?, ?> object) {

            return sanitizeObject(object);
        }

        if (value instanceof List<?> items) {

            List<Object> result = new ArrayList<>();

            for (Object item : items) {

                result.add(sanitizeValue(item));
            }

            return result;
        }

        /*
         * Null, Boolean and supported finite JSON numbers
         * were already validated by AuditWriteContract.
         */
        return value;
    }

    private static boolean validFencingCounter(
            Object value
    ) {

        return (
                value instanceof Byte
                        || value instanceof Short
                        || value instanceof Integer
                        || value instanceof Long

        ) && ((Number) value).longValue() > 0;
    }

    private static String normalizeKey(String key) {

        return key.toLowerCase(Locale.ROOT)
                .replaceAll("[^a-z0-9]", "");
    }

    static String sanitizeText(String input) {

        if (input == null) {

            return null;
        }

        /*
         * Normalize only for credential detection so
         * compatibility characters cannot trivially
         * conceal a known sensitive marker.
         */
        String detection = Normalizer.normalize(
                input,
                Normalizer.Form.NFKC
        );

        if (EXTRA_SENSITIVE_TEXT.matcher(detection).find()

                || REDACTED.equals(
                        ExecutionLogSanitizer
                                .sanitizeMessage(detection)
                )) {

            return REDACTED;
        }

        if (input.isBlank()) {

            return "";
        }

        /*
         * Reuse diagnostic control-character handling
         * and whole-string credential redaction.
         *
         * Oversized strings become omission markers;
         * no potentially sensitive prefix is retained.
         */
        return ExecutionLogSanitizer
                .sanitizeMessage(input);
    }
}
