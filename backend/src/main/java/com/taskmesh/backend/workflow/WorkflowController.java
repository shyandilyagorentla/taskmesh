package com.taskmesh.backend.workflow;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import org.springframework.security.access.AccessDeniedException;

import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.Map;
import java.util.UUID;

import static com.taskmesh.backend.workflow.WorkflowViews.*;

@RestController
@RequestMapping("/api/workflows")
public class WorkflowController {

    public record CreateRequest(

            @NotNull
            @Positive
            Long targetJobId,

            @NotNull
            UUID requestId

    ) {}

    private final WorkflowCreationService creation;

    private final WorkflowQueryService queries;

    public WorkflowController(
            WorkflowCreationService creation,
            WorkflowQueryService queries
    ) {

        this.creation = creation;

        this.queries = queries;
    }

    @PostMapping
    public ResponseEntity<RunResponse> create(
            @Valid @RequestBody CreateRequest request
    ) {

        var result = creation.create(

                request.targetJobId(),

                request.requestId()
        );

        RunResponse response =
                RunResponse.from(result.run());

        if (!result.created()) {

            return ResponseEntity.ok(response);
        }

        return ResponseEntity.created(

                URI.create(
                        "/api/workflows/"
                                + response.workflowId()
                )

        ).body(response);
    }

    @GetMapping
    public RunPage list(

            @RequestParam(
                    name = "afterId",
                    defaultValue = "0"
            )
            long afterId,

            @RequestParam(
                    name = "limit",
                    defaultValue = "20"
            )
            int limit
    ) {

        return queries.list(
                afterId,
                limit
        );
    }

    @GetMapping("/{workflowId}")
    public RunResponse get(

            @PathVariable("workflowId")
            UUID workflowId
    ) {

        return queries.get(workflowId);
    }

    @GetMapping("/{workflowId}/graph")
    public GraphResponse graph(

            @PathVariable("workflowId")
            UUID workflowId
    ) {

        return queries.graph(workflowId);
    }

    @ExceptionHandler(
            WorkflowCreationService
                    .RequestConflictException.class
    )
    public ResponseEntity<Map<String, String>> conflict() {

        return ResponseEntity.status(
                HttpStatus.CONFLICT
        ).body(
                Map.of(
                        "code",
                        "WORKFLOW_REQUEST_CONFLICT"
                )
        );
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> invalid() {

        return ResponseEntity.badRequest().body(
                Map.of(
                        "code",
                        "INVALID_WORKFLOW_REQUEST"
                )
        );
    }

    @ExceptionHandler(AccessDeniedException.class)
    public ResponseEntity<Map<String, String>> forbidden() {

        return ResponseEntity.status(
                HttpStatus.FORBIDDEN
        ).body(
                Map.of(
                        "code",
                        "WORKFLOW_ACCESS_DENIED"
                )
        );
    }
}
