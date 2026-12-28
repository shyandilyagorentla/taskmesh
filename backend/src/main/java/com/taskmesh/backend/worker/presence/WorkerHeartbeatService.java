package com.taskmesh.backend.worker.presence;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;
import java.util.UUID;

@Service
@ConditionalOnProperty(
        prefix = "taskmesh.worker.presence",
        name = "enabled",
        havingValue = "true"
)
public class WorkerHeartbeatService {

    private com.taskmesh.backend.realtime.RealtimeSignals realtimeSignals;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    void configureRealtimeSignals(
            com.taskmesh.backend.realtime.RealtimeSignals signals
    ) {
        this.realtimeSignals = signals;
    }


    static final String LOCK_WORKER_SQL = """
            SELECT
                instance_id,
                status,
                max_concurrent_jobs,
                heartbeat_interval_seconds
            FROM workers
            WHERE worker_id = ?
            FOR UPDATE
            """;

    static final String RECORD_HEARTBEAT_SQL = """
            UPDATE workers
            SET last_heartbeat_at = GREATEST(
                    registered_at,
                    last_heartbeat_at,
                    clock_timestamp()
                ),
                updated_at = GREATEST(
                    updated_at,
                    clock_timestamp()
                ),
                version = version + 1
            WHERE worker_id = ?
              AND instance_id = ?
              AND status IN (
                    'ONLINE',
                    'BUSY',
                    'DRAINING'
                )
            """;

    public enum RejectionReason {

        STALE_INSTANCE,

        INVALID_WORKER_STATUS,

        CAPACITY_MISMATCH,

        DRAINING_WORKER_ACCEPTING_WORK
    }

    public static final class HeartbeatRejectedException
            extends RuntimeException {

        private final RejectionReason reason;

        public HeartbeatRejectedException(
                RejectionReason reason
        ) {

            super(Objects.requireNonNull(reason).name());

            this.reason = reason;
        }

        public RejectionReason reason() {

            return reason;
        }
    }

    record RegisteredWorker(
            UUID instanceId,
            String status,
            int maxConcurrentJobs,
            int heartbeatIntervalSeconds
    ) {}

    private final JdbcTemplate jdbc;

    private final WorkerPresenceRedisRepository repository;

    public WorkerHeartbeatService(
            JdbcTemplate jdbc,
            WorkerPresenceRedisRepository repository
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.repository = Objects.requireNonNull(
                repository
        );
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public WorkerPresenceRedisRepository.UpdateResult receive(
            String authenticatedWorkerId,
            WorkerPresenceSnapshot snapshot
    ) {

        Objects.requireNonNull(snapshot);

        if (!snapshot.workerId()
                .equals(authenticatedWorkerId)) {

            throw new SecurityException(
                    "Worker identity mismatch"
            );
        }

        var workers = jdbc.query(
                LOCK_WORKER_SQL,

                (rs, rowNumber) ->
                        new RegisteredWorker(
                                rs.getObject(
                                        "instance_id",
                                        UUID.class
                                ),
                                rs.getString("status"),
                                rs.getInt("max_concurrent_jobs"),
                                rs.getInt(
                                        "heartbeat_interval_seconds"
                                )
                        ),

                authenticatedWorkerId
        );

        if (workers.isEmpty()) {

            throw new SecurityException(
                    "Worker registration unavailable"
            );
        }

        if (workers.size() != 1) {

            throw new IllegalStateException(
                    "Inconsistent worker registration"
            );
        }

        var worker = workers.getFirst();

        validate(worker, snapshot);

        var result = repository.update(
                snapshot,
                worker.heartbeatIntervalSeconds()
        );

        if (result == WorkerPresenceRedisRepository
                .UpdateResult.ACCEPTED) {

            recordAcceptedHeartbeat(
                    authenticatedWorkerId,
                    snapshot.workerInstanceId()
            );

            if (realtimeSignals != null) {
                realtimeSignals.afterCommit(
                        com.taskmesh.backend.realtime.RealtimeSignals
                                .Change.WORKERS
                );
            }
        }

        return result;
    }

    private void recordAcceptedHeartbeat(
            String workerId,
            UUID instanceId
    ) {

        int changed = jdbc.update(
                RECORD_HEARTBEAT_SQL,
                workerId,
                instanceId
        );

        if (changed != 1) {

            throw new IllegalStateException(
                    "Durable heartbeat update failed"
            );
        }
    }

    private static void validate(
            RegisteredWorker worker,
            WorkerPresenceSnapshot snapshot
    ) {

        if (!snapshot.workerInstanceId()
                .equals(worker.instanceId())) {

            throw new HeartbeatRejectedException(
                    RejectionReason.STALE_INSTANCE
            );
        }

        if (!"ONLINE".equals(worker.status())
                && !"BUSY".equals(worker.status())
                && !"DRAINING".equals(worker.status())) {

            throw new HeartbeatRejectedException(
                    RejectionReason.INVALID_WORKER_STATUS
            );
        }

        if (snapshot.maxConcurrentJobs()
                != worker.maxConcurrentJobs()) {

            throw new HeartbeatRejectedException(
                    RejectionReason.CAPACITY_MISMATCH
            );
        }

        if ("DRAINING".equals(worker.status())
                && snapshot.acceptingWork()) {

            throw new HeartbeatRejectedException(
                    RejectionReason.DRAINING_WORKER_ACCEPTING_WORK
            );
        }
    }
}
