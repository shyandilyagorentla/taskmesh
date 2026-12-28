package com.taskmesh.backend.worker;

import com.taskmesh.backend.repository.WorkerRepository;
import com.taskmesh.common.domain.WorkerStatus;

import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
@Transactional(isolation = Isolation.READ_COMMITTED)
public class WorkerLifecycleService {

    private final JdbcTemplate jdbcTemplate;
    private final WorkerRepository repository;
    private final WorkerRegistrationService registrationService;

    public WorkerLifecycleService(
            JdbcTemplate jdbcTemplate,
            WorkerRepository repository,
            WorkerRegistrationService registrationService
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.repository = repository;
        this.registrationService = registrationService;
    }

    public static final class LifecycleConflictException
            extends RuntimeException {

        public LifecycleConflictException() {
            super("Worker lifecycle state or instance conflict");
        }
    }

    private record LockedWorker(
            long id,
            UUID instanceId,
            WorkerStatus status,
            int activeJobs
    ) {}

    private LockedWorker lockWorker(String workerId) {

        var rows = jdbcTemplate.query(
                """
                SELECT id, instance_id, status, active_jobs
                FROM workers
                WHERE worker_id = ?
                FOR UPDATE
                """,
                (rs, rowNum) -> new LockedWorker(
                        rs.getLong("id"),
                        rs.getObject("instance_id", UUID.class),
                        WorkerStatus.valueOf(
                                rs.getString("status")
                        ),
                        rs.getInt("active_jobs")
                ),
                workerId
        );

        if (rows.size() != 1) {
            throw new LifecycleConflictException();
        }

        return rows.getFirst();
    }

    private void verifyInstance(
            LockedWorker worker,
            UUID instanceId
    ) {

        if (!worker.instanceId().equals(instanceId)) {
            throw new LifecycleConflictException();
        }
    }

    /**
     * Called while holding the durable worker row lock.
     *
     * Historical ownership is retained permanently.
     * Retirement is blocked only by unresolved work.
     */
    private void verifyIdleWorker(LockedWorker worker) {

        if (worker.activeJobs() != 0) {

            throw new LifecycleConflictException();
        }

        Boolean safe = jdbcTemplate.queryForObject(
                """
                SELECT NOT EXISTS (

                    SELECT 1

                    FROM execution_attempts

                    WHERE worker_id = ?
                      AND status = 'RUNNING'

                )

                AND NOT EXISTS (

                    SELECT 1

                    FROM execution_leases

                    WHERE worker_id = ?
                      AND status IN ('ACTIVE', 'REVOKED')

                )

                AND NOT EXISTS (

                    SELECT 1

                    FROM worker_result_inbox

                    WHERE worker_registry_id = ?
                      AND status = 'PENDING'

                )

                AND NOT EXISTS (

                    SELECT 1

                    FROM execution_assignment_intents

                    WHERE worker_registry_id = ?
                      AND status = 'OPEN'

                )
                """,

                Boolean.class,

                worker.id(),

                worker.id(),

                worker.id(),

                worker.id()
        );

        if (!Boolean.TRUE.equals(safe)) {

            throw new LifecycleConflictException();
        }
    }

    public WorkerRegistrationResponse ready(
            String workerId,
            UUID instanceId
    ) {

        var worker = lockWorker(workerId);

        verifyInstance(worker, instanceId);

        if (worker.status() == WorkerStatus.ONLINE) {
            return response(workerId);
        }

        if (worker.status() != WorkerStatus.REGISTERING
                || worker.activeJobs() != 0) {

            throw new LifecycleConflictException();
        }

        int changed = jdbcTemplate.update(
                """
                UPDATE workers
                SET status = 'ONLINE',
                    last_heartbeat_at = GREATEST(
                        registered_at,
                        clock_timestamp()
                    ),
                    disconnected_at = NULL,
                    updated_at = GREATEST(
                        updated_at,
                        clock_timestamp()
                    ),
                    version = version + 1
                WHERE id = ?
                  AND instance_id = ?
                  AND status = 'REGISTERING'
                  AND active_jobs = 0
                """,
                worker.id(),
                instanceId
        );

        requireSingleUpdate(changed);

        return response(workerId);
    }

    public WorkerRegistrationResponse offline(
            String workerId,
            UUID instanceId
    ) {

        var worker = lockWorker(workerId);

        verifyInstance(worker, instanceId);

        if (worker.status() == WorkerStatus.OFFLINE) {
            return response(workerId);
        }

        if (worker.status() != WorkerStatus.REGISTERING
                && worker.status() != WorkerStatus.ONLINE
                && worker.status() != WorkerStatus.DRAINING) {

            throw new LifecycleConflictException();
        }

        verifyIdleWorker(worker);

        int changed = jdbcTemplate.update(
                """
                UPDATE workers
                SET status = 'OFFLINE',
                    disconnected_at = GREATEST(
                        registered_at,
                        clock_timestamp()
                    ),
                    updated_at = GREATEST(
                        updated_at,
                        clock_timestamp()
                    ),
                    version = version + 1
                WHERE id = ?
                  AND instance_id = ?
                  AND active_jobs = 0
                  AND status IN (
                      'REGISTERING', 'ONLINE', 'DRAINING'
                  )
                """,
                worker.id(),
                instanceId
        );

        requireSingleUpdate(changed);

        return response(workerId);
    }

    public WorkerRegistrationResponse replace(
            WorkerRegistrationRequest request,
            UUID previousInstanceId
    ) {

        if (previousInstanceId == null
                || previousInstanceId.equals(
                        request.instanceId()
                )) {

            throw new LifecycleConflictException();
        }

        var worker = lockWorker(request.workerId());

        // An identical replacement retry is idempotent.
        if (worker.instanceId().equals(
                request.instanceId()
        )) {
            return registrationService.register(request);
        }

        verifyInstance(worker, previousInstanceId);

        if (worker.status() != WorkerStatus.OFFLINE) {
            throw new LifecycleConflictException();
        }

        verifyIdleWorker(worker);

        String jobTypesJson = request.supportedJobTypes()
                .stream()
                .sorted()
                .map(type -> "\"" + type.name() + "\"")
                .collect(
                        Collectors.joining(",", "[", "]")
                );

        final int changed;

        try {

            changed = jdbcTemplate.update(
                    """
                    UPDATE workers
                    SET instance_id = ?,
                        worker_name = ?,
                        hostname = ?,
                        status = 'REGISTERING',
                        software_version = ?,
                        max_concurrent_jobs = ?,
                        active_jobs = 0,
                        heartbeat_interval_seconds = ?,
                        supported_job_types = CAST(? AS jsonb),
                        metadata = '{}'::jsonb,
                        registered_at = clock_timestamp(),
                        last_heartbeat_at = NULL,
                        disconnected_at = NULL,
                        updated_at = GREATEST(
                            updated_at,
                            clock_timestamp()
                        ),
                        version = version + 1
                    WHERE id = ?
                      AND instance_id = ?
                      AND status = 'OFFLINE'
                      AND active_jobs = 0
                    """,
                    request.instanceId(),
                    request.workerName(),
                    request.hostname(),
                    request.softwareVersion(),
                    request.maxConcurrentJobs(),
                    request.heartbeatIntervalSeconds(),
                    jobTypesJson,
                    worker.id(),
                    previousInstanceId
            );

        } catch (DuplicateKeyException exception) {

            throw new LifecycleConflictException();
        }

        requireSingleUpdate(changed);

        // The previous process incarnation is retired.
        // Preserve its receipts for audit purposes, but
        // prevent its pending assignments from being used.
        jdbcTemplate.update(
                """
                UPDATE worker_assignment_inbox
                SET status = 'OBSOLETE',
                    obsolete_reason = 'WORKER_INSTANCE_REPLACED',
                    updated_at = GREATEST(
                        updated_at,
                        clock_timestamp()
                    ),
                    version = version + 1
                WHERE worker_id = ?
                  AND worker_instance_id = ?
                  AND status = 'PENDING'

                  AND NOT EXISTS (

                      SELECT 1

                      FROM execution_attempts a

                      WHERE a.assignment_event_id =
                          worker_assignment_inbox.event_id

                  )

                  AND NOT EXISTS (

                      SELECT 1

                      FROM execution_assignment_intents i

                      WHERE i.event_id =
                          worker_assignment_inbox.event_id

                        AND i.status = 'CLAIMED'

                  )
                """,
                request.workerId(),
                previousInstanceId
        );

        return response(request.workerId());
    }

    private static void requireSingleUpdate(int changed) {

        if (changed != 1) {
            throw new LifecycleConflictException();
        }
    }

    private WorkerRegistrationResponse response(
            String workerId
    ) {

        var worker = repository.findByWorkerId(workerId)
                .orElseThrow(
                        LifecycleConflictException::new
                );

        return new WorkerRegistrationResponse(
                worker.getId(),
                worker.getWorkerId(),
                worker.getInstanceId(),
                worker.getWorkerName(),
                worker.getStatus(),
                worker.getMaxConcurrentJobs(),
                worker.getActiveJobs(),
                worker.getHeartbeatIntervalSeconds(),
                List.copyOf(
                        worker.getSupportedJobTypes()
                ),
                worker.getRegisteredAt()
        );
    }
}
