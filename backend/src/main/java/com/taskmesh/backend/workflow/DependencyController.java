package com.taskmesh.backend.workflow;

import com.taskmesh.common.domain.DependencyType;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class DependencyController {

    public record CreateRequest(

            @NotNull
            @Positive
            Long jobId,

            @NotNull
            @Positive
            Long dependsOnJobId,

            @NotNull
            DependencyType dependencyType,

            @NotNull
            Boolean enabled

    ) {}

    public record UpdateRequest(

            @NotNull
            @PositiveOrZero
            Long expectedVersion,

            @NotNull
            DependencyType dependencyType,

            @NotNull
            Boolean enabled

    ) {}

    private final DependencyManagementService service;

    public DependencyController(
            DependencyManagementService service
    ) {

        this.service = service;
    }

    @PostMapping("/dependencies")
    public ResponseEntity<
            DependencyManagementService.Dependency
            > create(
            @Valid @RequestBody CreateRequest request
    ) {

        var result = service.create(
                request.jobId(),
                request.dependsOnJobId(),
                request.dependencyType(),
                request.enabled()
        );

        return ResponseEntity.created(
                URI.create(
                        "/api/dependencies/" + result.id()
                )
        ).body(result);
    }

    @GetMapping("/dependencies/{id}")
    public DependencyManagementService.Dependency get(
            @PathVariable("id") long id
    ) {

        return service.get(id);
    }

    @GetMapping("/jobs/{jobId}/dependencies")
    public DependencyManagementService.DependencyPage list(
            @PathVariable("jobId") long jobId,

            @RequestParam(defaultValue = "0")
            long afterId,

            @RequestParam(defaultValue = "20")
            int limit
    ) {

        return service.listForJob(
                jobId,
                afterId,
                limit
        );
    }

    @PutMapping("/dependencies/{id}")
    public DependencyManagementService.Dependency update(
            @PathVariable("id") long id,

            @Valid @RequestBody UpdateRequest request
    ) {

        return service.update(
                id,
                request.expectedVersion(),
                request.dependencyType(),
                request.enabled()
        );
    }

    @ExceptionHandler(
            DependencyManagementService
                    .DuplicateDependencyException.class
    )
    public ResponseEntity<Map<String, String>> duplicate() {

        return ResponseEntity.status(
                HttpStatus.CONFLICT
        ).body(
                Map.of(
                        "code",
                        "DEPENDENCY_ALREADY_EXISTS"
                )
        );
    }

    @ExceptionHandler(
            DependencyManagementService
                    .VersionConflictException.class
    )
    public ResponseEntity<Map<String, String>> conflict() {

        return ResponseEntity.status(
                HttpStatus.CONFLICT
        ).body(
                Map.of(
                        "code",
                        "DEPENDENCY_VERSION_CONFLICT"
                )
        );
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> invalid() {

        return ResponseEntity.badRequest().body(
                Map.of(
                        "code",
                        "INVALID_DEPENDENCY"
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
                        "DEPENDENCY_ACCESS_DENIED"
                )
        );
    }
}
