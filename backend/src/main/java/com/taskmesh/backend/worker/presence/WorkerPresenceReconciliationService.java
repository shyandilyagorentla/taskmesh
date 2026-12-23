package com.taskmesh.backend.worker.presence;

import com.taskmesh.backend.entity.Worker;
import com.taskmesh.common.domain.WorkerStatus;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Service
@ConditionalOnProperty(
        prefix = "taskmesh.worker.presence",
        name = "enabled",
        havingValue = "true"
)
public class WorkerPresenceReconciliationService {

    static final String LOCK_WORKER_SQL = """
            SELECT
                worker_id,
                instance_id,
                status,
                max_concurrent_jobs,
                active_jobs,
                heartbeat_interval_seconds,
                registered_at,
                last_heartbeat_at,
                version
            FROM workers
            WHERE worker_id = ?
            FOR UPDATE
            """;

    static final String DATABASE_TIME_SQL =
            "SELECT clock_timestamp()";

    record LockedWorker(
            Worker worker,
            long version
    ) {}

    public record Report(
            String workerId,
            UUID workerInstanceId,
            WorkerStatus durableStatus,
            long durableVersion,
            Instant lastHeartbeatAt,
            Instant evaluatedAt,
            WorkerPresenceReconciliationPolicy.Outcome outcome
    ) {}

    private final JdbcTemplate jdbc;

    private final WorkerPresenceRedisRepository presence;

    private final WorkerPresenceRedisPolicy redisPolicy;

    public WorkerPresenceReconciliationService(
            JdbcTemplate jdbc,
            WorkerPresenceRedisRepository presence,
            WorkerPresenceRedisPolicy redisPolicy
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.presence = Objects.requireNonNull(presence);

        this.redisPolicy = Objects.requireNonNull(
                redisPolicy
        );
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Optional<Report> reconcile(String workerId) {

        Objects.requireNonNull(workerId);

        if (workerId.isBlank()) {

            throw new IllegalArgumentException(
                    "Worker identity cannot be blank"
            );
        }

        var rows = jdbc.query(
                LOCK_WORKER_SQL,

                (rs, number) -> {

                    var worker = new Worker();

                    worker.setWorkerId(
                            rs.getString("worker_id")
                    );

                    worker.setInstanceId(
                            rs.getObject(
                                    "instance_id",
                                    UUID.class
                            )
                    );

                    worker.setStatus(
                            WorkerStatus.valueOf(
                                    rs.getString("status")
                            )
                    );

                    worker.setMaxConcurrentJobs(
                            rs.getInt("max_concurrent_jobs")
                    );

                    worker.setActiveJobs(
                            rs.getInt("active_jobs")
                    );

                    worker.setHeartbeatIntervalSeconds(
                            rs.getInt(
                                    "heartbeat_interval_seconds"
                            )
                    );

                    worker.setRegisteredAt(
                            rs.getObject(
                                    "registered_at",
                                    OffsetDateTime.class
                            ).toInstant()
                    );

                    var lastHeartbeat = rs.getObject(
                            "last_heartbeat_at",
                            OffsetDateTime.class
                    );

                    worker.setLastHeartbeatAt(
                            lastHeartbeat == null
                                    ? null
                                    : lastHeartbeat.toInstant()
                    );

                    return new LockedWorker(
                            worker,
                            rs.getLong("version")
                    );
                },

                workerId
        );

        if (rows.isEmpty()) {

            return Optional.empty();
        }

        if (rows.size() != 1) {

            throw new IllegalStateException(
                    "Inconsistent worker registration"
            );
        }

        var locked = rows.getFirst();

        var worker = locked.worker();

        WorkerPresenceLookup.Observation observation;

        if (WorkerPresenceReconciliationPolicy.monitors(
                worker.getStatus()
        )) {

            observation = WorkerPresenceLookup.observe(
                    presence,
                    worker.getWorkerId(),
                    worker.getInstanceId()
            );

        } else {

            // Non-operational registrations do not
            // require Redis presence monitoring.
            observation =
                    new WorkerPresenceLookup.Observation(
                            WorkerPresenceLookup.Status.MISSING,
                            Optional.empty()
                    );
        }

        Instant evaluatedAt = Objects.requireNonNull(
                jdbc.queryForObject(
                        DATABASE_TIME_SQL,
                        OffsetDateTime.class
                )
        ).toInstant();

        var outcome =
                WorkerPresenceReconciliationPolicy.evaluate(
                        worker,
                        observation,
                        evaluatedAt,
                        redisPolicy
                );

        return Optional.of(
                new Report(
                        worker.getWorkerId(),
                        worker.getInstanceId(),
                        worker.getStatus(),
                        locked.version(),
                        worker.getLastHeartbeatAt(),
                        evaluatedAt,
                        outcome
                )
        );
    }
}
