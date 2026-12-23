package com.taskmesh.backend.worker;

import jakarta.validation.Valid;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import org.springframework.security.core.Authentication;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashSet;

@RestController
@RequestMapping("/api/internal/workers")
public class WorkerRegistrationController {

    private final WorkerRegistrationService service;

    public WorkerRegistrationController(
            WorkerRegistrationService service
    ) {
        this.service = service;
    }

    @PostMapping("/register")
    public ResponseEntity<WorkerRegistrationResponse> register(
            @Valid @RequestBody WorkerRegistrationRequest request,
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

        try {

            return ResponseEntity.ok(
                    service.register(request)
            );

        } catch (
                WorkerRegistrationService
                        .RegistrationConflictException exception
        ) {

            return ResponseEntity.status(
                    HttpStatus.CONFLICT
            ).build();
        }
    }
}
