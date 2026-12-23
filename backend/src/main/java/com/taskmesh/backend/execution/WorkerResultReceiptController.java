package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.WorkerExecutionResultCodec;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

import org.springframework.security.core.Authentication;

import org.springframework.transaction.CannotCreateTransactionException;

import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.util.UUID;

@RestController
@RequestMapping("/api/internal/workers/results")
public class WorkerResultReceiptController {

    private final WorkerResultReceiptService service;

    private final WorkerExecutionResultCodec codec =
            new WorkerExecutionResultCodec();

    public WorkerResultReceiptController(
            WorkerResultReceiptService service
    ) {

        this.service = service;
    }

    public record ReceiptResponse(

            UUID reportId,

            String workerId,

            UUID workerInstanceId,

            WorkerResultReceiptService.Disposition disposition

    ) {}

    @PostMapping(
            value = "/receipt",
            consumes = MediaType.APPLICATION_JSON_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE
    )
    public ResponseEntity<ReceiptResponse> receive(
            HttpServletRequest request,
            Authentication authentication
    ) {

        int maximum =
                WorkerExecutionResultCodec.MAX_REPORT_BYTES;

        if (request.getContentLengthLong() > maximum) {

            return ResponseEntity.status(413).build();
        }

        byte[] body;

        try {

            // Bound the actual body, even when
            // Content-Length is absent.
            body = request.getInputStream()
                    .readNBytes(maximum + 1);

        } catch (IOException exception) {

            return ResponseEntity.badRequest().build();
        }

        if (body.length > maximum) {

            return ResponseEntity.status(413).build();
        }

        var report = codec.decode(body);

        if (!authentication.getName().equals(
                report.workerId()
        )) {

            return ResponseEntity.status(
                    HttpStatus.FORBIDDEN
            ).build();
        }

        // In normal HTTP processing, the service
        // transaction commits before acknowledgement.
        var disposition = service.receive(
                authentication.getName(),
                report
        );

        return ResponseEntity.ok(
                new ReceiptResponse(
                        report.reportId(),
                        report.workerId(),
                        report.workerInstanceId(),
                        disposition
                )
        );
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Void> invalidRequest() {

        return ResponseEntity.badRequest().build();
    }

    @ExceptionHandler(SecurityException.class)
    public ResponseEntity<Void> forbidden() {

        return ResponseEntity.status(
                HttpStatus.FORBIDDEN
        ).build();
    }

    @ExceptionHandler({
            WorkerResultReceiptService
                    .ReceiptConflictException.class,

            WorkerResultReceiptService
                    .OwnershipRejectedException.class
    })
    public ResponseEntity<Void> conflict() {

        return ResponseEntity.status(
                HttpStatus.CONFLICT
        ).build();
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
