package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.WorkerCancellationPoll;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.dao.DataAccessException;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.transaction.TransactionException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.util.Objects;
import java.util.UUID;

@RestController
public class WorkerCancellationController {

    private final WorkerCancellationService service;

    public WorkerCancellationController(
            WorkerCancellationService service
    ) {

        this.service = Objects.requireNonNull(service);
    }

    @PostMapping(
            value = WorkerCancellationPoll.PATH,
            produces = MediaType.APPLICATION_JSON_VALUE
    )
    public ResponseEntity<?> poll(
            HttpServletRequest request,
            Authentication authentication
    ) {

        if (authentication == null
                || !authentication.isAuthenticated()) {

            return ResponseEntity.status(
                    HttpStatus.UNAUTHORIZED
            ).build();
        }

        /*
         * Cancellation polling accepts query parameters
         * only. Reject body framing before parameter
         * parsing, including chunked HTTP requests.
         */
        if (!hasEmptyRequestBody(request)) {

            return ResponseEntity.badRequest().build();
        }

        String[] values = request.getParameterValues(
                "workerInstanceId"
        );

        if (values == null
                || values.length != 1
                || request.getParameterMap().size() != 1) {

            return ResponseEntity.badRequest().build();
        }

        UUID instanceId;

        try {

            instanceId = UUID.fromString(values[0]);

            if (!instanceId.toString().equals(values[0])) {

                return ResponseEntity.badRequest().build();
            }

        } catch (IllegalArgumentException exception) {

            return ResponseEntity.badRequest().build();
        }

        var response = service.poll(
                authentication.getName(),
                instanceId
        );

        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(response);
    }

    private boolean hasEmptyRequestBody(
            HttpServletRequest request
    ) {

        long length = request.getContentLengthLong();

        /*
         * This endpoint has no request payload.
         * Transfer encoding is therefore unsupported.
         */

        if (length > 0
                || request.getHeader(
                        "Transfer-Encoding"
                ) != null) {

            return false;
        }

        if (length == 0) {

            return true;
        }

        /*
         * A missing Content-Length does not establish
         * that the request is empty.
         *
         * Read at most one byte to distinguish an
         * empty request from an unexpected payload.
         */

        try {

            return request.getInputStream().read() == -1;

        } catch (IOException exception) {

            return false;
        }
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Void> invalidRequest() {

        return ResponseEntity.badRequest().build();
    }

    @ExceptionHandler(
            WorkerCancellationService
                    .StaleWorkerException.class
    )
    public ResponseEntity<Void> staleWorker() {

        return ResponseEntity.status(
                HttpStatus.CONFLICT
        ).build();
    }

    @ExceptionHandler({
            DataAccessException.class,
            TransactionException.class,
            IllegalStateException.class
    })
    public ResponseEntity<Void> unavailable() {

        return ResponseEntity.status(
                HttpStatus.SERVICE_UNAVAILABLE
        ).build();
    }
}
