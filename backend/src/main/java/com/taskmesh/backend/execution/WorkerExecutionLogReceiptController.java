package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.WorkerExecutionLogReceipt;
import com.taskmesh.common.execution.WorkerExecutionLogReceiptCodec;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

import org.springframework.security.core.Authentication;
import org.springframework.transaction.CannotCreateTransactionException;

import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.util.Objects;

@RestController
public class WorkerExecutionLogReceiptController {

    private final WorkerExecutionLogReceiptService service;

    private final WorkerExecutionLogReceiptCodec codec =
            new WorkerExecutionLogReceiptCodec();

    public WorkerExecutionLogReceiptController(
            WorkerExecutionLogReceiptService service
    ) {

        this.service = Objects.requireNonNull(service);
    }

    @PostMapping(
            value = WorkerExecutionLogReceipt.PATH,
            consumes = MediaType.APPLICATION_JSON_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE
    )
    public ResponseEntity<byte[]> receive(

            HttpServletRequest request,

            Authentication authentication

    ) {

        if (authentication == null
                || !authentication.isAuthenticated()) {

            return ResponseEntity.status(401).build();
        }

        boolean worker = authentication.getAuthorities()
                .stream()
                .anyMatch(authority ->
                        "ROLE_WORKER".equals(
                                authority.getAuthority()
                        )
                );

        if (!worker) {
            return ResponseEntity.status(403).build();
        }

        /*
         * No query parameters or compressed bodies are
         * part of the identity-only receipt protocol.
         */
        if (request.getQueryString() != null
                || request.getHeader("Content-Encoding") != null) {

            return ResponseEntity.badRequest().build();
        }

        int maximum =
                WorkerExecutionLogReceipt.MAX_REQUEST_BYTES;

        if (request.getContentLengthLong() > maximum) {

            return ResponseEntity.status(413).build();
        }

        final byte[] body;

        try {

            body = request.getInputStream()
                    .readNBytes(maximum + 1);

        } catch (IOException exception) {

            return ResponseEntity.badRequest().build();
        }

        if (body.length > maximum) {

            return ResponseEntity.status(413).build();
        }

        var receipt = codec.decode(body);

        if (!authentication.getName().equals(
                receipt.workerId()
        )) {

            return ResponseEntity.status(403).build();
        }

        /*
         * The service transaction completes before
         * the HTTP acknowledgment is returned.
         */
        var acknowledgment = service.receive(
                authentication.getName(),
                receipt
        );

        return ResponseEntity.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .body(
                        codec.encodeAcknowledgment(
                                acknowledgment
                        )
                );
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Void> invalidRequest() {

        return ResponseEntity.badRequest().build();
    }

    @ExceptionHandler(
            WorkerExecutionLogReceiptService.ReceiptException.class
    )
    public ResponseEntity<Void> receiptRejected(
            WorkerExecutionLogReceiptService.ReceiptException failure
    ) {

        int status = switch (failure.reason()) {

            case OWNERSHIP_REJECTED -> 403;

            case RECEIPT_PENDING -> 503;

            case RECEIPT_REJECTED -> 409;
        };

        return ResponseEntity.status(status).build();
    }

    @ExceptionHandler(
            ExecutionLogService.AppendException.class
    )
    public ResponseEntity<Void> appendRejected() {

        return ResponseEntity.status(409).build();
    }

    @ExceptionHandler({
            TransientDataAccessException.class,
            RecoverableDataAccessException.class,
            DataAccessResourceFailureException.class,
            CannotCreateTransactionException.class
    })
    public ResponseEntity<Void> unavailable() {

        return ResponseEntity.status(503).build();
    }
}
