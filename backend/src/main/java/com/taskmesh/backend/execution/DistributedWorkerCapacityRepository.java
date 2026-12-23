package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.JobType;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.stereotype.Component;

import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;
import java.util.UUID;

/**
 * Durable worker capacity operations.
 *
 * Reservations must participate in the enclosing execution
 * ownership transaction. A reservation must never be committed
 * independently of its corresponding execution attempt and lease.
 *
 * Live presence validation is the responsibility of the
 * distributed claim coordinator.
 *
 * Component registration intentionally preserves domain input
 * validation exceptions. JdbcTemplate handles SQL exception
 * translation independently.
 */
@Component
public class DistributedWorkerCapacityRepository {

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    private static final String RESERVE_SQL = """
            UPDATE workers
            SET active_jobs = active_jobs + 1,
                updated_at = GREATEST(
                    updated_at,
                    clock_timestamp()
                ),
                version = version + 1
            WHERE worker_id = ?
              AND instance_id = ?
              AND status IN ('ONLINE', 'BUSY')
              AND active_jobs >= 0
              AND active_jobs < max_concurrent_jobs
              AND jsonb_exists(
                    supported_job_types,
                    ?
                  )
            """;

    private final JdbcTemplate jdbc;

    public DistributedWorkerCapacityRepository(
            JdbcTemplate jdbc
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /**
     * Atomically reserves one durable worker execution slot.
     *
     * This operation does not independently establish execution
     * ownership or verify live Redis presence.
     *
     * The caller must complete the attempt, lease and execution
     * state mutations in the same transaction.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean tryReserve(
            String workerId,
            UUID workerInstanceId,
            JobType jobType
    ) {

        validateIdentity(
                workerId,
                workerInstanceId
        );

        Objects.requireNonNull(
                jobType,
                "Job type is required"
        );

        int updated = jdbc.update(
                RESERVE_SQL,
                workerId,
                workerInstanceId,
                jobType.name()
        );

        if (updated > 1) {

            throw new IllegalStateException(
                    "Multiple worker rows reserved"
            );
        }

        return updated == 1;
    }

    private static void validateIdentity(
            String workerId,
            UUID workerInstanceId
    ) {

        if (workerId == null
                || !workerId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )) {

            throw new IllegalArgumentException(
                    "Invalid worker ID"
            );
        }

        if (workerInstanceId == null
                || NIL_UUID.equals(workerInstanceId)) {

            throw new IllegalArgumentException(
                    "Invalid worker instance ID"
            );
        }
    }
}
