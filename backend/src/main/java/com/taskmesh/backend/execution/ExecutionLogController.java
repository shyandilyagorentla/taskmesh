package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.LogLevel;

import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.util.MultiValueMap;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.DateTimeException;
import java.time.Instant;

import java.util.Objects;
import java.util.Set;
import java.util.UUID;

@RestController
public class ExecutionLogController {

    private static final Set<String> ALLOWED_PARAMETERS =
            Set.of(
                    "page",
                    "size",
                    "level",
                    "attemptId",
                    "from",
                    "to"
            );

    private final ExecutionLogReadService service;

    public ExecutionLogController(
            ExecutionLogReadService service
    ) {

        this.service = Objects.requireNonNull(service);
    }

    @GetMapping("/api/executions/{executionId}/logs")
    public ResponseEntity<ExecutionLogQueryService.LogSlice>
    list(

            @PathVariable("executionId")
            UUID executionId,

            @RequestParam
            MultiValueMap<String, String> parameters

    ) {

        var filter = parse(parameters);

        var result = service.read(executionId, filter);

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(result);
    }

    private static ExecutionLogQueryService.Filter parse(
            MultiValueMap<String, String> parameters
    ) {

        /*
         * Reject unsupported fields, ambiguous duplicate
         * parameters and explicit empty values.
         */
        for (var entry : parameters.entrySet()) {

            if (!ALLOWED_PARAMETERS.contains(entry.getKey())

                    || entry.getValue().size() != 1

                    || entry.getValue().getFirst() == null

                    || entry.getValue().getFirst().isBlank()) {

                throw ExecutionApiException.invalidQuery();
            }
        }

        try {

            String page = parameters.getFirst("page");

            String size = parameters.getFirst("size");

            String level = parameters.getFirst("level");

            String attempt = parameters.getFirst("attemptId");

            return new ExecutionLogQueryService.Filter(

                    page == null

                            ? 0

                            : parseInteger(page),

                    size == null

                            ? 20

                            : parseInteger(size),

                    level == null

                            ? null

                            : LogLevel.valueOf(level),

                    attempt == null

                            ? null

                            : parseAttempt(attempt),

                    parseTimestamp(parameters.getFirst("from")),

                    parseTimestamp(parameters.getFirst("to"))
            );

        } catch (
                IllegalArgumentException
                | DateTimeException exception
        ) {

            throw ExecutionApiException.invalidQuery();
        }
    }

    private static int parseInteger(String value) {

        if (!value.matches("[0-9]{1,10}")) {

            throw ExecutionApiException.invalidQuery();
        }

        return Integer.parseInt(value);
    }

    private static long parseAttempt(String value) {

        if (!value.matches("[0-9]{1,19}")) {

            throw ExecutionApiException.invalidQuery();
        }

        return Long.parseLong(value);
    }

    private static Instant parseTimestamp(String value) {

        if (value == null) {

            return null;
        }

        if (value.length() > 40) {

            throw ExecutionApiException.invalidQuery();
        }

        return Instant.parse(value);
    }
}
