package com.taskmesh.backend.worker;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;

import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashSet;
import java.util.UUID;

@RestController
@RequestMapping("/api/internal/workers")
public class WorkerLifecycleController {

    private final WorkerLifecycleService service;

    public WorkerLifecycleController(
            WorkerLifecycleService service
    ) {
        this.service = service;
    }

    public record InstanceRequest(
            @NotNull UUID instanceId
    ) {}

    @PostMapping("/ready")
    public ResponseEntity<WorkerRegistrationResponse> ready(
            @Valid @RequestBody InstanceRequest request,
            Authentication authentication
    ) {

        return ResponseEntity.ok(
                service.ready(
                        authentication.getName(),
                        request.instanceId()
                )
        );
    }

    @PostMapping("/offline")
    public ResponseEntity<WorkerRegistrationResponse> offline(
            @Valid @RequestBody InstanceRequest request,
            Authentication authentication
    ) {

        return ResponseEntity.ok(
                service.offline(
                        authentication.getName(),
                        request.instanceId()
                )
        );
    }

    @PostMapping("/replace")
    public ResponseEntity<WorkerRegistrationResponse> replace(
            @Valid @RequestBody WorkerRegistrationRequest request,
            @RequestHeader("X-TaskMesh-Previous-Instance-Id")
            UUID previousInstanceId,
            Authentication authentication
    ) {

        if (!authentication.getName().equals(
                request.workerId()
        )) {

            return ResponseEntity.status(
                    HttpStatus.FORBIDDEN
            ).build();
        }

        if (new HashSet<>(
                request.supportedJobTypes()
        ).size() != request.supportedJobTypes().size()) {

            return ResponseEntity.badRequest().build();
        }

        return ResponseEntity.ok(
                service.replace(
                        request,
                        previousInstanceId
                )
        );
    }

    @ExceptionHandler({
            WorkerLifecycleService.LifecycleConflictException.class,
            WorkerRegistrationService.RegistrationConflictException.class
    })
    public ResponseEntity<Void> conflict(
            RuntimeException exception
    ) {

        return ResponseEntity.status(
                HttpStatus.CONFLICT
        ).build();
    }
}
