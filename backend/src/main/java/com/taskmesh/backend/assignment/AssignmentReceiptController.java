package com.taskmesh.backend.assignment;

import com.taskmesh.common.event.EventJsonCodec;
import com.taskmesh.common.event.ExecutionAssignmentEvent;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;

import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/internal/workers/assignments")
public class AssignmentReceiptController {

    private final AssignmentReceiptService service;

    private final EventJsonCodec codec =
            new EventJsonCodec();

    public AssignmentReceiptController(
            AssignmentReceiptService service
    ) {

        this.service = service;
    }

    public record ReceiptRequest(

            @NotBlank
            @Size(max = 249)
            String topic,

            @NotBlank
            @Size(max = 150)
            String partitionKey,

            @NotNull
            @PositiveOrZero
            Integer partition,

            @NotNull
            @PositiveOrZero
            Long offset,

            @NotBlank
            @Size(max = 65536)
            String eventJson

    ) {}

    public record ReceiptResponse(

            UUID eventId,

            String workerId,

            UUID workerInstanceId,

            AssignmentReceiptService.Disposition disposition

    ) {}

    @PostMapping("/receipt")
    public ResponseEntity<ReceiptResponse> receive(
            @Valid @RequestBody ReceiptRequest request,
            Authentication authentication
    ) {

        var event = codec.decode(
                request.topic(),
                request.partitionKey(),
                request.eventJson()
        );

        var assignment =
                ExecutionAssignmentEvent.fromEnvelope(event);

        if (!authentication.getName().equals(
                assignment.workerId()
        )) {

            return ResponseEntity.status(
                    HttpStatus.FORBIDDEN
            ).build();
        }

        // The service transaction must commit before
        // a successful response is returned.
        var disposition = service.receive(
                authentication.getName(),
                request.topic(),
                request.partitionKey(),
                request.partition(),
                request.offset(),
                request.eventJson()
        );

        return ResponseEntity.ok(
                new ReceiptResponse(
                        event.eventId(),
                        assignment.workerId(),
                        assignment.workerInstanceId(),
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

    @ExceptionHandler(
            AssignmentReceiptService
                    .ReceiptConflictException.class
    )
    public ResponseEntity<Void> conflict() {

        return ResponseEntity.status(
                HttpStatus.CONFLICT
        ).build();
    }

    @ExceptionHandler(
            AssignmentReceiptService
                    .ReceiptRetryableException.class
    )
    public ResponseEntity<Void> unavailable() {

        return ResponseEntity.status(
                HttpStatus.SERVICE_UNAVAILABLE
        ).build();
    }
}
