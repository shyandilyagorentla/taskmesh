package com.taskmesh.backend.worker;

import jakarta.validation.Valid;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;

import org.springframework.http.ResponseEntity;

import org.springframework.security.access.prepost.PreAuthorize;

import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.taskmesh.common.domain.WorkerStatus;
import org.springframework.http.CacheControl;
import org.springframework.web.bind.annotation.RequestParam;

import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/admin/workers")
@PreAuthorize("hasRole('ADMIN')")
public class WorkerDrainController {

    private final WorkerDrainService service;

    public WorkerDrainController(
            WorkerDrainService service
    ) {

        this.service = service;
    }

    public record DrainBody(

            @NotNull
            UUID expectedInstanceId,

            @NotNull
            @PositiveOrZero
            Long expectedVersion
    ) {}


    @GetMapping
    public ResponseEntity<WorkerDrainService.WorkerInventoryPage> inventory(
            @RequestParam(required = false) String workerId,
            @RequestParam(required = false) WorkerStatus status,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size
    ) {
        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(
                    service.inventory(workerId, status, page, size)
                );
    }

    @GetMapping("/{workerId}")
    public ResponseEntity<WorkerDrainService.WorkerState> get(
            @PathVariable String workerId
    ) {

        return ResponseEntity.ok(
                service.get(workerId)
        );
    }

    @PostMapping("/{workerId}/drain")
    public ResponseEntity<WorkerDrainService.WorkerState> drain(
            @PathVariable String workerId,

            @Valid @RequestBody DrainBody request
    ) {

        return ResponseEntity.ok(
                service.drain(
                        workerId,

                        new WorkerDrainService.DrainRequest(
                                request.expectedInstanceId(),
                                request.expectedVersion()
                        )
                )
        );
    }

    @ExceptionHandler(
            WorkerDrainService.DrainException.class
    )
    public ResponseEntity<Map<String, String>> handle(
            WorkerDrainService.DrainException exception
    ) {

        return ResponseEntity
                .status(exception.status())

                .body(
                        Map.of(
                                "errorCode",
                                        exception.getErrorCode(),

                                "message",
                                        exception.getMessage()
                        )
                );
    }
}
