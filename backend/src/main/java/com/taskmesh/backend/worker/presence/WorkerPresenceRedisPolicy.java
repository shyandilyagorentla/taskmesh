package com.taskmesh.backend.worker.presence;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

public final class WorkerPresenceRedisPolicy {

    private static final Pattern NAMESPACE_PATTERN =
            Pattern.compile(
                    "^[a-z0-9][a-z0-9-]{0,31}$"
            );

    private static final Pattern WORKER_ID_PATTERN =
            Pattern.compile(
                    "^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$"
            );

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    public static final int MIN_HEARTBEAT_INTERVAL = 1;

    public static final int MAX_HEARTBEAT_INTERVAL = 300;

    public static final int TTL_MULTIPLIER = 3;

    public static final Duration MIN_PRESENCE_TTL =
            Duration.ofSeconds(5);

    public static final Duration MAX_PRESENCE_TTL =
            Duration.ofSeconds(900);

    public static final Duration WATERMARK_TTL =
            Duration.ofHours(24);

    public record Keys(
            String presenceKey,
            String watermarkKey
    ) {}

    private final String namespace;

    public WorkerPresenceRedisPolicy(String namespace) {

        Objects.requireNonNull(
                namespace,
                "namespace"
        );

        if (!NAMESPACE_PATTERN.matcher(namespace).matches()) {

            throw new IllegalArgumentException(
                    "Invalid Redis presence namespace"
            );
        }

        this.namespace = namespace;
    }

    public String namespace() {

        return namespace;
    }

    public Keys keysFor(
            WorkerPresenceSnapshot snapshot
    ) {

        Objects.requireNonNull(snapshot);

        return keysFor(
                snapshot.workerId(),
                snapshot.workerInstanceId()
        );
    }

    public Keys keysFor(
            String workerId,
            UUID workerInstanceId
    ) {

        Objects.requireNonNull(
                workerId,
                "workerId"
        );

        Objects.requireNonNull(
                workerInstanceId,
                "workerInstanceId"
        );

        if (!WORKER_ID_PATTERN.matcher(workerId).matches()) {

            throw new IllegalArgumentException(
                    "Invalid worker identity"
            );
        }

        if (NIL_UUID.equals(workerInstanceId)) {

            throw new IllegalArgumentException(
                    "Invalid worker instance identity"
            );
        }

        String prefix =
                "taskmesh:"
                        + namespace
                        + ":presence:v1:"
                        + "{"
                        + namespace
                        + ":"
                        + workerId
                        + "}:"
                        + workerInstanceId;

        return new Keys(
                prefix + ":snapshot",
                prefix + ":watermark"
        );
    }

    public Duration presenceTtl(
            int heartbeatIntervalSeconds
    ) {

        if (heartbeatIntervalSeconds
                    < MIN_HEARTBEAT_INTERVAL

                || heartbeatIntervalSeconds
                    > MAX_HEARTBEAT_INTERVAL) {

            throw new IllegalArgumentException(
                    "Invalid heartbeat interval"
            );
        }

        long seconds = Math.max(
                MIN_PRESENCE_TTL.toSeconds(),

                (long) heartbeatIntervalSeconds
                        * TTL_MULTIPLIER
        );

        return Duration.ofSeconds(seconds);
    }

    public Duration watermarkTtl() {

        return WATERMARK_TTL;
    }
}
