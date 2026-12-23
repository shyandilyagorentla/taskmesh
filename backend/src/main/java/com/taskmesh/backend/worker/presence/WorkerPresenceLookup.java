package com.taskmesh.backend.worker.presence;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.springframework.dao.DataAccessException;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public final class WorkerPresenceLookup {

    private WorkerPresenceLookup() {}

    public enum Status {

        PRESENT,

        MISSING,

        LOOKUP_FAILED,

        INVALID_PRESENCE
    }

    public record Observation(
            Status status,
            Optional<WorkerPresenceSnapshot> snapshot
    ) {

        public Observation {

            Objects.requireNonNull(status);
            Objects.requireNonNull(snapshot);

            if ((status == Status.PRESENT)
                    != snapshot.isPresent()) {

                throw new IllegalArgumentException(
                        "Inconsistent presence observation"
                );
            }
        }

        public boolean present() {

            return status == Status.PRESENT;
        }

        public boolean failed() {

            return status == Status.LOOKUP_FAILED
                    || status == Status.INVALID_PRESENCE;
        }
    }

    public static Observation observe(
            WorkerPresenceRedisRepository repository,
            String workerId,
            UUID instanceId
    ) {

        Objects.requireNonNull(repository);
        Objects.requireNonNull(workerId);
        Objects.requireNonNull(instanceId);

        if (workerId.isBlank()) {

            throw new IllegalArgumentException(
                    "Worker identity cannot be blank"
            );
        }

        Optional<WorkerPresenceSnapshot> snapshot;

        try {

            snapshot = repository.find(
                    workerId,
                    instanceId
            );

        } catch (DataAccessException exception) {

            // Includes connection failures, timeouts
            // and Redis command execution errors.
            return empty(Status.LOOKUP_FAILED);

        } catch (
                IllegalStateException
                | IllegalArgumentException exception
        ) {

            // Invalid or inconsistent presence data.
            return empty(Status.INVALID_PRESENCE);
        }

        if (snapshot.isEmpty()) {

            return empty(Status.MISSING);
        }

        return new Observation(
                Status.PRESENT,
                snapshot
        );
    }

    private static Observation empty(
            Status status
    ) {

        return new Observation(
                status,
                Optional.empty()
        );
    }
}
