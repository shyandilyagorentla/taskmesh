package com.taskmesh.backend.deadletter;

import com.taskmesh.common.domain.DeadLetterStatus;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import org.springframework.http.converter.HttpMessageNotReadableException;

import org.springframework.web.bind.annotation.*;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import java.net.URI;
import java.util.Map;
import java.util.UUID;

import static com.taskmesh.backend.deadletter.DeadLetterDtos.*;

@RestController
@RequestMapping("/api/dead-letters")
public class DeadLetterController {

    private final DeadLetterManagementService management;

    private final DeadLetterReplayService replays;

    public DeadLetterController(
            DeadLetterManagementService management,
            DeadLetterReplayService replays
    ) {

        this.management = management;

        this.replays = replays;
    }

    /*
     * Boxed Long distinguishes a missing expectedVersion
     * from the valid initial version zero.
     */
    public record ReplayBody(
            UUID requestId,
            Long expectedVersion
    ) {
    }

    @GetMapping
    public DeadLetterPageResponse list(

            @RequestParam(
                    name = "status",
                    required = false
            )
            DeadLetterStatus status,

            @RequestParam(
                    name = "jobId",
                    required = false
            )
            Long jobId,

            @RequestParam(
                    name = "ownerId",
                    required = false
            )
            Long ownerId,

            @RequestParam(
                    name = "afterExecutionId",
                    required = false
            )
            UUID afterExecutionId,

            @RequestParam(
                    name = "limit",
                    defaultValue = "25"
            )
            int limit

    ) {

        return management.list(
                status,
                jobId,
                ownerId,
                afterExecutionId,
                limit
        );
    }

    @GetMapping("/{executionId}")
    public DeadLetterResponse get(

            @PathVariable("executionId")
            UUID executionId

    ) {

        return management.getByExecutionId(
                executionId
        );
    }

    @PostMapping("/{executionId}/replay")
    public ResponseEntity<ReplayResponse> replay(

            @PathVariable("executionId")
            UUID executionId,

            @RequestBody ReplayBody body

    ) {

        if (body == null
                || body.requestId() == null
                || body.expectedVersion() == null) {

            throw DeadLetterException.invalidQuery();
        }

        ReplayResponse response = replays.replay(

                executionId,

                new ReplayRequest(
                        body.requestId(),
                        body.expectedVersion()
                )
        );

        if (response.duplicate()) {

            return ResponseEntity.ok(response);
        }

        return ResponseEntity.created(

                URI.create(
                        "/api/executions/"
                        + response.replayExecutionId()
                )

        ).body(response);
    }

    @ExceptionHandler(DeadLetterException.class)
    public ResponseEntity<Map<String, String>> handleDeadLetterError(
            DeadLetterException exception
    ) {

        HttpStatus status = switch (exception.getCode()) {

            case DEAD_LETTER_NOT_FOUND ->
                    HttpStatus.NOT_FOUND;

            case DEAD_LETTER_FORBIDDEN ->
                    HttpStatus.FORBIDDEN;

            case INVALID_DEAD_LETTER_QUERY ->
                    HttpStatus.BAD_REQUEST;

            case DEAD_LETTER_VERSION_CONFLICT,

                 DEAD_LETTER_ALREADY_REPLAYED,

                 DEAD_LETTER_REQUEST_CONFLICT,

                 DEAD_LETTER_JOB_NOT_ACTIVE ->
                    HttpStatus.CONFLICT;
        };

        return ResponseEntity.status(status).body(

                Map.of(
                        "errorCode",
                        exception.getCode().name(),

                        "message",
                        exception.getMessage()
                )
        );
    }

    @ExceptionHandler({
            HttpMessageNotReadableException.class,
            MethodArgumentTypeMismatchException.class
    })
    public ResponseEntity<Map<String, String>> handleInvalidRequest() {

        return handleDeadLetterError(
                DeadLetterException.invalidQuery()
        );
    }
}
