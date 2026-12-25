package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.WorkerExecutionGrant;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

import org.springframework.boot.autoconfigure.condition
        .ConditionalOnProperty;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;

import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import org.springframework.security.core.Authentication;

import org.springframework.transaction.CannotCreateTransactionException;

import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Objects;
import java.util.UUID;

@RestController
@RequestMapping("/api/internal/workers/assignments")
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed.runtime",
        name = "enabled",
        havingValue = "true"
)
public class DistributedWorkerClaimController {

    private final DistributedWorkerClaimHandoffService handoff;

    public DistributedWorkerClaimController(
            DistributedWorkerClaimHandoffService handoff
    ) {

        this.handoff = Objects.requireNonNull(handoff);
    }

    public record ClaimNextRequest(
            @NotNull UUID workerInstanceId
    ) {}

    @PostMapping("/claim-next")
    public ResponseEntity<WorkerExecutionGrant> claimNext(
            @Valid @RequestBody ClaimNextRequest request,
            Authentication authentication
    ) {

        var grant = handoff.claimNext(
                authentication.getName(),
                request.workerInstanceId()
        );

        if (grant.isEmpty()) {

            return ResponseEntity.noContent()
                    .cacheControl(CacheControl.noStore())
                    .build();
        }

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(grant.orElseThrow());
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Void> invalidRequest() {

        return ResponseEntity.badRequest().build();
    }

    @ExceptionHandler({
            TransientDataAccessException.class,
            RecoverableDataAccessException.class,
            DataAccessResourceFailureException.class,
            CannotCreateTransactionException.class
    })
    public ResponseEntity<Void> unavailable() {

        return ResponseEntity.status(
                HttpStatus.SERVICE_UNAVAILABLE
        ).build();
    }
}
