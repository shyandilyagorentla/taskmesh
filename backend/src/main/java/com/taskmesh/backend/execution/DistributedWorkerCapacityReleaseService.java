package com.taskmesh.backend.execution;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.stereotype.Component;

import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;
import java.util.UUID;

/**
 * Releases durable worker capacity exactly once for a
 * matching execution ownership generation.
 *
 * The enclosing lifecycle transaction must establish the
 * terminal attempt state and update the execution state.
 *
 * This component does not independently finalize executions.
 *
 * Callers must preserve worker -> parent job -> execution
 * -> attempt -> lease ordering when acquiring lifecycle locks.
 */
@Component
public class DistributedWorkerCapacityReleaseService {

    public enum ReleaseMode {

        RELEASED,

        EXPIRED
    }

    public record Ownership(
            long workerRegistryId,
            UUID workerInstanceId,
            long executionRowId,
            long attemptId,
            long fencingToken
    ) {

        public Ownership {

            if (workerRegistryId <= 0
                    || executionRowId <= 0
                    || attemptId <= 0
                    || fencingToken <= 0) {

                throw new IllegalArgumentException(
                        "Invalid execution ownership identifiers"
                );
            }

            if (workerInstanceId == null
                    || workerInstanceId.equals(
                            new UUID(0L, 0L)
                    )) {

                throw new IllegalArgumentException(
                        "Invalid worker instance identity"
                );
            }
        }
    }

    private record LockedLease(
            long id,
            String status,
            boolean expired
    ) {}

    private final JdbcTemplate jdbc;

    public DistributedWorkerCapacityReleaseService(
            JdbcTemplate jdbc
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /**
     * Returns true only when the matching active lease
     * is transitioned and one durable slot is released.
     *
     * Missing, stale, duplicate or ineligible ownership
     * returns false without changing durable state.
     *
     * Counter inconsistencies abort the transaction.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean tryRelease(
            Ownership ownership,
            ReleaseMode mode
    ) {

        Objects.requireNonNull(ownership);
        Objects.requireNonNull(mode);

        var workers = jdbc.queryForList(
                """
                SELECT active_jobs
                FROM workers
                WHERE id = ?
                  AND instance_id = ?
                FOR UPDATE
                """,

                Integer.class,

                ownership.workerRegistryId(),
                ownership.workerInstanceId()
        );

        if (workers.isEmpty()) {

            return false;
        }

        int activeJobs = workers.getFirst();

        var attempts = jdbc.queryForList(
                """
                SELECT status
                FROM execution_attempts
                WHERE id = ?
                  AND execution_id = ?
                  AND worker_id = ?
                  AND worker_instance_id = ?
                  AND fencing_token = ?
                FOR UPDATE
                """,

                String.class,

                ownership.attemptId(),
                ownership.executionRowId(),
                ownership.workerRegistryId(),
                ownership.workerInstanceId(),
                ownership.fencingToken()
        );

        if (attempts.isEmpty()) {

            return false;
        }

        if (!eligibleAttempt(
                attempts.getFirst(),
                mode
        )) {

            return false;
        }

        var leases = jdbc.query(
                """
                SELECT id,
                       status,
                       expires_at <= clock_timestamp()
                           AS expired
                FROM execution_leases
                WHERE execution_id = ?
                  AND attempt_id = ?
                  AND worker_id = ?
                  AND worker_instance_id = ?
                  AND fencing_token = ?
                FOR UPDATE
                """,

                (rs, rowNumber) -> new LockedLease(
                        rs.getLong("id"),
                        rs.getString("status"),
                        rs.getBoolean("expired")
                ),

                ownership.executionRowId(),
                ownership.attemptId(),
                ownership.workerRegistryId(),
                ownership.workerInstanceId(),
                ownership.fencingToken()
        );

        if (leases.isEmpty()) {

            return false;
        }

        LockedLease lease = leases.getFirst();

        if (!lease.status().equals("ACTIVE")) {

            return false;
        }

        if (mode == ReleaseMode.EXPIRED
                && !lease.expired()) {

            return false;
        }

        // A matching active lease must correspond
        // to a previously reserved durable slot.
        if (activeJobs <= 0) {

            throw new IllegalStateException(
                    "Active execution lease has no "
                    + "reserved worker capacity"
            );
        }

        String reason =
                mode == ReleaseMode.EXPIRED
                        ? "LEASE_EXPIRED"
                        : "ATTEMPT_COMPLETED";

        int released = jdbc.update(
                """
                UPDATE execution_leases
                SET status = ?,
                    released_at = GREATEST(
                        renewed_at,
                        clock_timestamp()
                    ),
                    release_reason = ?,
                    updated_at = GREATEST(
                        updated_at,
                        clock_timestamp()
                    ),
                    version = version + 1
                WHERE id = ?
                  AND status = 'ACTIVE'
                  AND (
                      ? = 'RELEASED'
                      OR expires_at <= clock_timestamp()
                  )
                """,

                mode.name(),
                reason,
                lease.id(),
                mode.name()
        );

        if (released != 1) {

            throw new IllegalStateException(
                    "Locked execution lease transition failed"
            );
        }

        int decremented = jdbc.update(
                """
                UPDATE workers
                SET active_jobs = active_jobs - 1,
                    updated_at = GREATEST(
                        updated_at,
                        clock_timestamp()
                    ),
                    version = version + 1
                WHERE id = ?
                  AND instance_id = ?
                  AND active_jobs > 0
                """,

                ownership.workerRegistryId(),
                ownership.workerInstanceId()
        );

        if (decremented != 1) {

            throw new IllegalStateException(
                    "Worker capacity release failed"
            );
        }

        return true;
    }

    private static boolean eligibleAttempt(
            String status,
            ReleaseMode mode
    ) {

        return switch (mode) {

            case RELEASED -> switch (status) {

                case "SUCCEEDED",
                     "FAILED",
                     "CANCELLED",
                     "TIMED_OUT" -> true;

                default -> false;
            };

            case EXPIRED ->
                    status.equals("ABANDONED");
        };
    }
}
