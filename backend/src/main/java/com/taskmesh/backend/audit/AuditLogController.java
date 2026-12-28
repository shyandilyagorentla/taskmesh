package com.taskmesh.backend.audit;

import com.taskmesh.backend.audit.AuditLogQueryService.Filter;
import com.taskmesh.backend.audit.AuditLogQueryService.AuditSlice;
import com.taskmesh.backend.audit.AuditLogQueryService.AuditDetail;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

@RestController
@RequestMapping("/api/admin/audit-logs")
public class AuditLogController {

    private static final Set<String> ALLOWED = Set.of(
            "page",
            "size",
            "actorType",
            "actorUserId",
            "action",
            "resourceType",
            "resourceId",
            "outcome",
            "correlationId",
            "from",
            "to"
    );

    private final AuditLogQueryService service;
    private final AuditHistoryAccessService accesses;

    public AuditLogController(
            AuditLogQueryService service,
            AuditHistoryAccessService accesses
    ) {
        this.service = service;
        this.accesses = accesses;
    }

    @GetMapping
    public ResponseEntity<AuditSlice> list(
            HttpServletRequest request
    ) {

        Map<String, String[]> parameters =
                request.getParameterMap();

        validate(parameters);

        Filter filter = new Filter(
                integer(parameters, "page", 0),
                integer(parameters, "size",
                        AuditLogQueryService.DEFAULT_SIZE),
                enumValue(parameters, "actorType",
                        AuditActorType.class),
                longValue(parameters, "actorUserId"),
                value(parameters, "action"),
                value(parameters, "resourceType"),
                value(parameters, "resourceId"),
                enumValue(parameters, "outcome",
                        AuditOutcome.class),
                uuid(value(parameters, "correlationId")),
                timestamp(value(parameters, "from")),
                timestamp(value(parameters, "to"))
        );

        AuditSlice result = service.query(filter);

        recordAccess(null, result.content().size());

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(result);
    }

    @GetMapping("/{auditId}")
    public ResponseEntity<AuditDetail> detail(
            @PathVariable("auditId") String auditId,
            HttpServletRequest request
    ) {

        if (!request.getParameterMap().isEmpty()) {
            throw invalidQuery();
        }

        AuditDetail result = service.detail(uuid(auditId));

        recordAccess(result.summary().auditId(), 1);

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(result);
    }

    private void recordAccess(UUID auditId, int count) {

        try {

            accesses.recordAccess(auditId, count);

        } catch (
                org.springframework.dao.DataAccessException
                | org.springframework.transaction.TransactionException
                failure
        ) {

            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "Audit access temporarily unavailable"
            );
        }
    }

    private static void validate(
            Map<String, String[]> parameters
    ) {

        for (var entry : parameters.entrySet()) {

            String[] values = entry.getValue();

            if (!ALLOWED.contains(entry.getKey())

                    || values == null
                    || values.length != 1
                    || values[0] == null
                    || values[0].isBlank()

                    || !values[0].equals(
                        values[0].strip()
                    )) {

                throw invalidQuery();
            }
        }
    }

    private static String value(
            Map<String, String[]> parameters,
            String name
    ) {

        String[] values = parameters.get(name);

        return values == null ? null : values[0];
    }

    private static int integer(
            Map<String, String[]> parameters,
            String name,
            int fallback
    ) {

        String input = value(parameters, name);

        if (input == null) {
            return fallback;
        }

        if (!input.matches("0|[1-9][0-9]*")) {
            throw invalidQuery();
        }

        try {
            return Integer.parseInt(input);
        } catch (NumberFormatException failure) {
            throw invalidQuery();
        }
    }

    private static Long longValue(
            Map<String, String[]> parameters,
            String name
    ) {

        String input = value(parameters, name);

        if (input == null) {
            return null;
        }

        if (!input.matches("[1-9][0-9]*")) {
            throw invalidQuery();
        }

        try {
            return Long.parseLong(input);
        } catch (NumberFormatException failure) {
            throw invalidQuery();
        }
    }

    private static <T extends Enum<T>> T enumValue(
            Map<String, String[]> parameters,
            String name,
            Class<T> type
    ) {

        String input = value(parameters, name);

        if (input == null) {
            return null;
        }

        try {
            return Enum.valueOf(type, input);
        } catch (IllegalArgumentException failure) {
            throw invalidQuery();
        }
    }

    private static UUID uuid(String input) {

        if (input == null) {
            return null;
        }

        try {

            UUID parsed = UUID.fromString(input);

            if (!parsed.toString().equalsIgnoreCase(input)) {
                throw invalidQuery();
            }

            return parsed;

        } catch (IllegalArgumentException failure) {
            throw invalidQuery();
        }
    }

    private static Instant timestamp(String input) {

        if (input == null) {
            return null;
        }

        if (!input.matches(
                "[0-9]{4}-[0-9]{2}-[0-9]{2}T"
                + "(?:[01][0-9]|2[0-3]):"
                + "[0-5][0-9]:[0-5][0-9]"
                + "(?:\\.[0-9]{1,6})?Z"
        )) {
            throw invalidQuery();
        }

        try {
            return Instant.parse(input);
        } catch (DateTimeParseException failure) {
            throw invalidQuery();
        }
    }

    private static ResponseStatusException invalidQuery() {

        return new ResponseStatusException(
                HttpStatus.BAD_REQUEST,
                "Invalid audit query"
        );
    }
}
