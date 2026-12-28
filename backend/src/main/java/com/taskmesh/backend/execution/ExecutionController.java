package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.ExecutionStatus;

import jakarta.validation.Valid;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

import static com.taskmesh.backend.execution.ExecutionDtos.*;

@RestController
public class ExecutionController {

    private final ExecutionService executionService;

    public ExecutionController(
            ExecutionService executionService
    ) {

        this.executionService = executionService;
    }

    @PostMapping("/api/jobs/{jobId}/executions")
    @ResponseStatus(HttpStatus.CREATED)
    public ExecutionResponse trigger(
            @PathVariable Long jobId
    ) {

        return executionService.trigger(jobId);
    }

    @GetMapping("/api/jobs/{jobId}/executions")
    public ExecutionPageResponse list(
            @PathVariable Long jobId,

            @RequestParam(required = false)
            ExecutionStatus status,

            @RequestParam(defaultValue = "0")
            int page,

            @RequestParam(defaultValue = "20")
            int size
    ) {

        return executionService.list(
                jobId, status, page, size
        );
    }

    @GetMapping("/api/executions/{executionId}")
    public ExecutionResponse getById(
            @PathVariable UUID executionId
    ) {

        return executionService.getById(executionId);
    }

    @PostMapping("/api/executions/{executionId}/retry")
    public ExecutionResponse retry(
            @PathVariable UUID executionId,
            @Valid @RequestBody ManualRetryRequest request
    ) {

        return executionService.retry(
                executionId,
                request
        );
    }

    @PostMapping(
            "/api/admin/jobs/{jobId}/executions/cancel"
    )
    public AdminCancellationResponse cancelBatch(

            @PathVariable Long jobId,

            @Valid @RequestBody
            AdminCancellationRequest request

    ) {

        return executionService.cancelBatch(
                jobId,
                request
        );
    }

    @PostMapping("/api/executions/{executionId}/cancel")
    public ExecutionResponse cancel(
            @PathVariable UUID executionId,
            @Valid @RequestBody CancelExecutionRequest request
    ) {

        return executionService.cancel(
                executionId,
                request
        );
    }
}
