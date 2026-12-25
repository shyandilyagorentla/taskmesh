package com.taskmesh.backend.workflow;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static com.taskmesh.backend.workflow.WorkflowModels.*;

@RestController
@RequestMapping("/api/workflows")
public class WorkflowCancellationController {

    public record CancelWorkflowRequest(

            @NotNull
            @PositiveOrZero
            Long expectedVersion

    ) {}

    public record CancelWorkflowResponse(

            UUID workflowId,

            long targetJobId,

            long requestedBy,

            WorkflowRunStatus status,

            Instant cancellationRequestedAt,

            Instant completedAt,

            Instant createdAt,

            Instant updatedAt,

            long version

    ) {

        static CancelWorkflowResponse from(Run run) {

            return new CancelWorkflowResponse(

                    run.workflowId(),

                    run.targetJobId(),

                    run.requestedBy(),

                    run.status(),

                    run.cancellationRequestedAt(),

                    run.completedAt(),

                    run.createdAt(),

                    run.updatedAt(),

                    run.version()
            );
        }
    }

    private final WorkflowCancellationCommandService commands;

    public WorkflowCancellationController(
            WorkflowCancellationCommandService commands
    ) {

        this.commands = Objects.requireNonNull(commands);
    }

    @PostMapping("/{workflowId}/cancel")
    public ResponseEntity<CancelWorkflowResponse> cancel(

            @PathVariable UUID workflowId,

            @Valid
            @RequestBody CancelWorkflowRequest request

    ) {

        Run run = commands.cancel(

                workflowId,

                request.expectedVersion()
        );

        var response = CancelWorkflowResponse.from(run);

        if (run.status().isTerminal()) {

            return ResponseEntity.ok(response);
        }

        return ResponseEntity.accepted().body(response);
    }

    @ExceptionHandler(
            WorkflowCancellationCommandService
                    .CancellationRejected.class
    )
    public ResponseEntity<Map<String, String>> handleRejection(

            WorkflowCancellationCommandService
                    .CancellationRejected exception

    ) {

        HttpStatus status = switch (exception.reason()) {

            case ACCESS_DENIED -> HttpStatus.FORBIDDEN;

            case VERSION_CONFLICT -> HttpStatus.CONFLICT;

            case INVALID_REQUEST -> HttpStatus.BAD_REQUEST;
        };

        String code = switch (exception.reason()) {

            case ACCESS_DENIED ->
                    "WORKFLOW_ACCESS_DENIED";

            case VERSION_CONFLICT ->
                    "WORKFLOW_VERSION_CONFLICT";

            case INVALID_REQUEST ->
                    "INVALID_WORKFLOW_CANCELLATION";
        };

        return ResponseEntity.status(status)
                .body(
                        Map.of(
                                "code", code,
                                "message", exception.getMessage()
                        )
                );
    }
}
