package com.taskmesh.backend.worker.presence;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.transaction.TransactionException;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

@RestController
@ConditionalOnProperty(
        prefix = "taskmesh.worker.presence",
        name = "enabled",
        havingValue = "true"
)
public class WorkerHeartbeatController {

    public static final int MAX_REQUEST_BYTES = 4096;

    public static final int HEARTBEAT_VERSION = 1;

    private static final Set<String> REQUEST_FIELDS = Set.of(
            "heartbeatVersion",
            "workerId",
            "workerInstanceId",
            "heartbeatSequence",
            "maxConcurrentJobs",
            "occupiedExecutionSlots",
            "pendingResultCapacity",
            "occupiedPendingResultSlots",
            "acceptingWork"
    );

    private final JsonMapper mapper = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private final WorkerHeartbeatService service;

    public WorkerHeartbeatController(
            WorkerHeartbeatService service
    ) {

        this.service = Objects.requireNonNull(service);
    }

    public record HeartbeatResponse(
            String workerId,
            UUID workerInstanceId,
            long heartbeatSequence,
            WorkerPresenceRedisRepository.UpdateResult disposition
    ) {}

    @PostMapping(
            value = "/api/internal/workers/heartbeat",
            consumes = MediaType.APPLICATION_JSON_VALUE,
            produces = MediaType.APPLICATION_JSON_VALUE
    )
    public ResponseEntity<?> receive(
            HttpServletRequest request,
            Authentication authentication
    ) {

        if (authentication == null
                || !authentication.isAuthenticated()) {

            return ResponseEntity.status(
                    HttpStatus.UNAUTHORIZED
            ).build();
        }

        if (request.getContentLengthLong()
                > MAX_REQUEST_BYTES) {

            return ResponseEntity.status(413).build();
        }

        WorkerPresenceSnapshot snapshot;

        try {

            byte[] body = request.getInputStream()
                    .readNBytes(MAX_REQUEST_BYTES + 1);

            if (body.length > MAX_REQUEST_BYTES) {

                return ResponseEntity.status(413).build();
            }

            snapshot = decode(body);

        } catch (IOException | RuntimeException exception) {

            return ResponseEntity.badRequest().build();
        }

        try {

            var disposition = service.receive(
                    authentication.getName(),
                    snapshot
            );

            var response = new HeartbeatResponse(
                    snapshot.workerId(),
                    snapshot.workerInstanceId(),
                    snapshot.heartbeatSequence(),
                    disposition
            );

            return switch (disposition) {

                case ACCEPTED, DUPLICATE ->
                        ResponseEntity.ok(response);

                case STALE, CONFLICT ->
                        ResponseEntity.status(
                                HttpStatus.CONFLICT
                        ).body(response);
            };

        } catch (SecurityException exception) {

            return ResponseEntity.status(
                    HttpStatus.FORBIDDEN
            ).build();

        } catch (
                WorkerHeartbeatService
                        .HeartbeatRejectedException exception
        ) {

            if (exception.reason()
                    == WorkerHeartbeatService.RejectionReason
                            .DRAINING_WORKER_ACCEPTING_WORK) {

                /*
                 * Identity, instance and capacity have
                 * already been validated under the
                 * worker registry lock.
                 *
                 * This is a control notification,
                 * not an accepted heartbeat.
                 */

                return ResponseEntity
                        .status(HttpStatus.CONFLICT)
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("Cache-Control", "no-store")
                        .body(Map.of(
                                "workerId",
                                        snapshot.workerId(),

                                "workerInstanceId",
                                        snapshot.workerInstanceId()
                                                .toString(),

                                "heartbeatSequence",
                                        snapshot.heartbeatSequence(),

                                "disposition",
                                        "DRAIN_REQUIRED"
                        ));
            }

            return ResponseEntity.status(
                    HttpStatus.CONFLICT
            ).build();

        } catch (
                DataAccessException
                | TransactionException
                | IllegalStateException exception
        ) {

            return ResponseEntity.status(
                    HttpStatus.SERVICE_UNAVAILABLE
            ).build();
        }
    }

    private WorkerPresenceSnapshot decode(byte[] body)
            throws IOException {

        String json = StandardCharsets.UTF_8
                .newDecoder()
                .decode(ByteBuffer.wrap(body))
                .toString();

        Map<?, ?> fields = mapper.readValue(
                json,
                Map.class
        );

        if (fields == null
                || !fields.keySet().equals(REQUEST_FIELDS)) {

            throw new IllegalArgumentException(
                    "Invalid heartbeat fields"
            );
        }

        if (integer(fields, "heartbeatVersion")
                != HEARTBEAT_VERSION) {

            throw new IllegalArgumentException(
                    "Unsupported heartbeat version"
            );
        }

        String workerId = string(fields, "workerId");

        String instanceValue =
                string(fields, "workerInstanceId");

        UUID instanceId =
                UUID.fromString(instanceValue);

        if (!instanceId.toString().equals(instanceValue)) {

            throw new IllegalArgumentException(
                    "Noncanonical worker instance identity"
            );
        }

        Object accepting = fields.get("acceptingWork");

        if (!(accepting instanceof Boolean acceptingWork)) {

            throw new IllegalArgumentException(
                    "Invalid admission state"
            );
        }

        return new WorkerPresenceSnapshot(
                workerId,
                instanceId,
                longInteger(fields, "heartbeatSequence"),
                integer(fields, "maxConcurrentJobs"),
                integer(fields, "occupiedExecutionSlots"),
                integer(fields, "pendingResultCapacity"),
                integer(fields, "occupiedPendingResultSlots"),
                acceptingWork
        );
    }

    private static String string(
            Map<?, ?> fields,
            String name
    ) {

        if (fields.get(name) instanceof String value) {

            return value;
        }

        throw new IllegalArgumentException(
                "Invalid heartbeat string field"
        );
    }

    private static int integer(
            Map<?, ?> fields,
            String name
    ) {

        return Math.toIntExact(
                longInteger(fields, name)
        );
    }

    private static long longInteger(
            Map<?, ?> fields,
            String name
    ) {

        Object value = fields.get(name);

        if (value instanceof Integer number) {

            return number.longValue();
        }

        if (value instanceof Long number) {

            return number;
        }

        throw new IllegalArgumentException(
                "Invalid heartbeat integer field"
        );
    }
}
