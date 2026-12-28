package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.event.LifecycleEventService;
import com.taskmesh.backend.audit.AuditWriteService;

import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Coordinates retries for finalized distributed ownership.
 *
 * Discovery is advisory. Every transition revalidates
 * eligibility under parent-job and execution locks.
 *
 * This service never reserves or releases worker
 * capacity and never creates execution attempts.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed",
        name = "enabled",
        havingValue = "true"
)
public class DistributedExecutionRetryService {

    public static final int MAX_BATCH_SIZE = 100;

    public record Candidate(
            long executionRowId,
            UUID executionId,
            long jobId,
            String status,
            long executionVersion,
            int attemptNumber,
            long attemptRowId,
            long attemptVersion,
            long leaseRowId,
            long leaseVersion,
            OffsetDateTime nextRetryAt
    ) {}

    private static final String ELIGIBLE_SQL = """
            SELECT

                e.id AS execution_row_id,
                e.execution_id,
                e.job_id,
                e.status,
                e.version AS execution_version,
                e.attempt_count,
                e.next_retry_at,

                a.id AS attempt_row_id,
                a.version AS attempt_version,

                l.id AS lease_row_id,
                l.version AS lease_version

            FROM job_executions e

            JOIN jobs j
                ON j.id = e.job_id

            JOIN execution_attempts a
                ON a.execution_id = e.id

               AND a.attempt_number =
                   e.attempt_count

            JOIN execution_leases l
                ON l.execution_id = e.id

               AND l.attempt_id = a.id

               AND l.worker_id = a.worker_id

               AND l.worker_instance_id =
                   a.worker_instance_id

               AND l.fencing_token =
                   a.fencing_token

            JOIN execution_assignment_intents i
                ON i.event_id =
                   a.assignment_event_id

               AND i.execution_row_id = e.id

               AND i.worker_registry_id =
                   a.worker_id

               AND i.worker_instance_id =
                   a.worker_instance_id

            WHERE j.status = 'ACTIVE'

              AND e.execution_engine = 'DISTRIBUTED'

              AND e.attempt_count > 0

              AND e.completed_at IS NULL

              AND e.cancellation_requested_at IS NULL

              AND e.result_payload IS NULL

              AND a.completed_at IS NOT NULL

              AND a.completed_at >= a.started_at

              AND a.completed_at <=
                  statement_timestamp()

              AND a.started_at = e.started_at

              AND l.acquired_at = a.started_at

              AND l.released_at IS NOT NULL

              AND l.released_at >= a.completed_at

              AND i.status = 'CLAIMED'

              AND i.job_type = e.job_type

              AND i.expected_execution_version <
                  e.version

              AND (

                  (
                      e.status = 'FAILED'

                      AND a.status = 'FAILED'

                      AND a.error_code =
                          'TRANSIENT_FAILURE'
                  )

                  OR

                  (
                      e.status = 'TIMED_OUT'

                      AND (
                          (
                              a.status = 'TIMED_OUT'

                              AND a.error_code =
                                  'TIMED_OUT'
                          )

                          OR

                          (
                              a.status = 'ABANDONED'

                              AND a.error_code =
                                  'LEASE_EXPIRED'
                          )
                      )
                  )

                  OR

                  (
                      e.status = 'RETRY_SCHEDULED'

                      AND e.next_retry_at <=
                          statement_timestamp()

                      AND e.available_at <=
                          statement_timestamp()

                      AND e.attempt_count <
                          e.max_retries + 1

                      AND (
                          (
                              a.status = 'FAILED'

                              AND a.error_code =
                                  'TRANSIENT_FAILURE'
                          )

                          OR

                          (
                              a.status = 'TIMED_OUT'

                              AND a.error_code =
                                  'TIMED_OUT'
                          )

                          OR

                          (
                              a.status = 'ABANDONED'

                              AND a.error_code =
                                  'LEASE_EXPIRED'
                          )
                      )
                  )
              )

              AND (

                  (
                      a.status IN ('FAILED', 'TIMED_OUT')

                      AND l.status = 'RELEASED'

                      AND l.release_reason =
                          'ATTEMPT_COMPLETED'

                      AND EXISTS (

                          SELECT 1

                          FROM worker_result_inbox r

                          WHERE r.attempt_id = a.id

                            AND r.execution_row_id = e.id

                            AND r.assignment_event_id =
                                a.assignment_event_id

                            AND r.worker_registry_id =
                                a.worker_id

                            AND r.worker_instance_id =
                                a.worker_instance_id

                            AND r.fencing_token =
                                a.fencing_token

                            AND r.execution_version - 1 =
                                i.expected_execution_version

                            AND r.status = 'APPLIED'

                            AND r.reported_status =
                                a.status

                            AND r.error_code =
                                a.error_code

                            AND r.finished_at =
                                a.completed_at
                      )
                  )

                  OR

                  (
                      a.status = 'ABANDONED'

                      AND l.status = 'EXPIRED'

                      AND l.release_reason =
                          'LEASE_EXPIRED'

                      AND l.released_at >=
                          l.expires_at

                      AND NOT EXISTS (

                          SELECT 1

                          FROM worker_result_inbox r

                          WHERE r.attempt_id = a.id
                      )
                  )
              )

              AND NOT EXISTS (

                  SELECT 1

                  FROM execution_attempts other_attempt

                  WHERE other_attempt.execution_id = e.id

                    AND other_attempt.status = 'RUNNING'
              )

              AND NOT EXISTS (

                  SELECT 1

                  FROM execution_leases other_lease

                  WHERE other_lease.execution_id = e.id

                    AND other_lease.status IN (
                        'ACTIVE',
                        'REVOKED'
                    )
              )

              AND NOT EXISTS (

                  SELECT 1

                  FROM execution_assignment_intents
                      other_intent

                  WHERE other_intent.execution_row_id =
                        e.id

                    AND other_intent.status = 'OPEN'
              )

              AND NOT EXISTS (

                  SELECT 1

                  FROM worker_result_inbox pending_result

                  WHERE pending_result.execution_row_id =
                        e.id

                    AND pending_result.status = 'PENDING'
              )
            """;

    private final JdbcTemplate jdbc;

    private final EntityManager entityManager;

    private final AuditWriteService auditWriter;

    private final LifecycleEventService lifecycleEvents;

    private final ExecutionQueueAdmissionPolicy admission;

    public DistributedExecutionRetryService(
            JdbcTemplate jdbc,
            EntityManager entityManager,
            AuditWriteService auditWriter,
            LifecycleEventService lifecycleEvents,
            ExecutionQueueAdmissionPolicy admission
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.entityManager =
                Objects.requireNonNull(entityManager);

        this.auditWriter =
                Objects.requireNonNull(auditWriter);

        this.lifecycleEvents =
                Objects.requireNonNull(lifecycleEvents);

        this.admission =
                Objects.requireNonNull(admission);
    }

    @Transactional(
            readOnly = true,
            isolation = Isolation.READ_COMMITTED
    )
    public List<Candidate> discover(int limit) {

        if (limit < 1 || limit > MAX_BATCH_SIZE) {

            throw new IllegalArgumentException(
                    "Retry discovery limit must be between 1 and 100"
            );
        }

        return List.copyOf(
                queryCandidates(
                        ELIGIBLE_SQL + """
                                ORDER BY

                                    COALESCE(
                                        e.next_retry_at,
                                        a.completed_at
                                    ),

                                    e.id

                                LIMIT ?
                                """,

                        limit
                )
        );
    }

    @Transactional(
            readOnly = true,
            isolation = Isolation.READ_COMMITTED
    )
    public List<Candidate> discoverAfter(int limit, long afterExecutionRowId) {

        if (afterExecutionRowId < 0) {
            throw new IllegalArgumentException(
                    "Recovery cursor must not be negative"
            );
        }

        if (limit < 1 || limit > MAX_BATCH_SIZE) {

            throw new IllegalArgumentException(
                    "Retry discovery limit must be between 1 and 100"
            );
        }

        return List.copyOf(
                queryCandidates(
                        ELIGIBLE_SQL + """
                                AND e.id > ?
                        ORDER BY e.id ASC
                        LIMIT ?
                                """,

                        afterExecutionRowId,

                        limit
                )
        );
    }

    /**
     * Performs one retry lifecycle transition.
     *
     * FAILED/TIMED_OUT -> RETRY_SCHEDULED
     * FAILED/TIMED_OUT -> DEAD_LETTER
     * RETRY_SCHEDULED -> QUEUED
     */
    @Transactional(
            isolation = Isolation.READ_COMMITTED
    )
    public boolean advance(Candidate candidate) {

        Objects.requireNonNull(candidate);

        String isolation = jdbc.queryForObject(
                "SHOW transaction_isolation",
                String.class
        );

        if (!"read committed".equals(isolation)) {

            throw new IllegalStateException(
                    "Retry coordination requires READ_COMMITTED"
            );
        }

        /*
         * No worker state is mutated here.
         * Preserve parent job -> execution ordering
         * without acquiring a worker lock afterward.
         */
        if (!lockOne(
                """
                SELECT id

                FROM jobs

                WHERE id = ?
                  AND status = 'ACTIVE'

                FOR UPDATE
                """,

                candidate.jobId()
        )) {

            return false;
        }

        if (!lockOne(
                """
                SELECT id

                FROM job_executions

                WHERE id = ?
                  AND execution_id = ?
                  AND job_id = ?
                  AND version = ?
                  AND status = ?

                FOR UPDATE
                """,

                candidate.executionRowId(),
                candidate.executionId(),
                candidate.jobId(),
                candidate.executionVersion(),
                candidate.status()
        )) {

            return false;
        }

        /*
         * Revalidate the complete finalized ownership
         * after acquiring the lifecycle locks.
         */
        var eligible = queryCandidates(
                ELIGIBLE_SQL + """
                        AND e.id = ?
                        """,

                candidate.executionRowId()
        );

        if (eligible.size() != 1
                || !eligible.getFirst().equals(candidate)) {

            return false;
        }

        JobExecution execution = entityManager.find(
                JobExecution.class,
                candidate.executionRowId()
        );

        if (execution == null) {

            throw new IllegalStateException(
                    "Retry execution disappeared"
            );
        }

        entityManager.refresh(execution);

        OffsetDateTime now =
                Objects.requireNonNull(
                        jdbc.queryForObject(
                                "SELECT clock_timestamp()",
                                OffsetDateTime.class
                        )
                );

        Map<String, Object> previous =
                snapshot(execution);

        EventType eventType;

        ExecutionStatus target;

        int updated;

        if (execution.getStatus()
                == ExecutionStatus.RETRY_SCHEDULED) {

            if (!ExecutionRetryTimestampPolicy.isDue(
                    execution.getNextRetryAt(),
                    execution.getAvailableAt(),
                    now.toInstant()
            )

                    || !ExecutionRetryEligibilityPolicy.hasRemainingAttempts(
                        execution.getAttemptCount(),
                        execution.getMaxRetries()
                )) {

                return false;
            }

            // Retain RETRY_SCHEDULED and its existing
            // timestamp while queue capacity is exhausted.

            if (!admission.tryAdmit()) {

                return false;
            }

            target = ExecutionStatus.QUEUED;

            eventType = EventType.EXECUTION_QUEUED;

            ExecutionStateMachine.validateTransition(
                    execution.getStatus(),
                    target
            );

            updated = jdbc.update(
                    """
                    UPDATE job_executions

                    SET status = 'QUEUED',

                        queued_at = ?,

                        started_at = NULL,

                        completed_at = NULL,

                        next_retry_at = NULL,

                        result_payload = NULL,

                        error_message = NULL,

                        updated_at = GREATEST(
                            updated_at,
                            CAST(? AS timestamptz)
                        ),

                        version = version + 1

                    WHERE id = ?

                      AND version = ?

                      AND status = 'RETRY_SCHEDULED'

                      AND next_retry_at <=
                          CAST(? AS timestamptz)

                      AND available_at <=
                          CAST(? AS timestamptz)
                    """,

                    now,
                    now,
                    candidate.executionRowId(),
                    candidate.executionVersion(),
                    now,
                    now
            );

        } else if (!ExecutionRetryEligibilityPolicy.hasRemainingAttempts(
                        execution.getAttemptCount(),
                        execution.getMaxRetries()
                )) {

            target = ExecutionStatus.DEAD_LETTER;

            eventType =
                    EventType.EXECUTION_DEAD_LETTERED;

            ExecutionStateMachine.validateTransition(
                    execution.getStatus(),
                    target
            );

            updated = jdbc.update(
                    """
                    UPDATE job_executions

                    SET status = 'DEAD_LETTER',

                        completed_at = ?,

                        next_retry_at = NULL,

                        updated_at = GREATEST(
                            updated_at,
                            CAST(? AS timestamptz)
                        ),

                        version = version + 1

                    WHERE id = ?

                      AND version = ?

                      AND status IN (
                          'FAILED',
                          'TIMED_OUT'
                      )
                    """,

                    now,
                    now,
                    candidate.executionRowId(),
                    candidate.executionVersion()
            );

        } else {

            target = ExecutionStatus.RETRY_SCHEDULED;

            eventType =
                    EventType.EXECUTION_RETRY_SCHEDULED;

            ExecutionStateMachine.validateTransition(
                    execution.getStatus(),
                    target
            );

            ExecutionRetryConfiguration retryConfiguration =
                    new ExecutionRetryConfiguration(
                            execution.getRetryStrategy(),
                            execution.getMaxRetries(),
                            execution.getRetryDelaySeconds(),
                            execution.getRetryMaxDelaySeconds(),
                            execution.getRetryJitterPercent()
                    );

            OffsetDateTime retryAt =
                    ExecutionRetryTimestampPolicy.nextRetryAt(
                            retryConfiguration,
                            execution.getAttemptCount(),
                            now.toInstant()
                    ).atOffset(now.getOffset());

            updated = jdbc.update(
                    """
                    UPDATE job_executions

                    SET status = 'RETRY_SCHEDULED',

                        next_retry_at = ?,

                        available_at = ?,

                        updated_at = GREATEST(
                            updated_at,
                            CAST(? AS timestamptz)
                        ),

                        version = version + 1

                    WHERE id = ?

                      AND version = ?

                      AND status IN (
                          'FAILED',
                          'TIMED_OUT'
                      )
                    """,

                    retryAt,
                    retryAt,
                    now,
                    candidate.executionRowId(),
                    candidate.executionVersion()
            );
        }

        if (updated != 1) {

            throw new IllegalStateException(
                    "Locked retry transition failed"
            );
        }

        entityManager.refresh(execution);

        if (execution.getStatus() != target

                || execution.getVersion()
                    != Math.addExact(
                            candidate.executionVersion(),
                            1L
                    )

                || execution.getAttemptCount()
                    != candidate.attemptNumber()) {

            throw new IllegalStateException(
                    "Retry transition state mismatch"
            );
        }

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.SYSTEM);

        audit.setActorIdentifier(
                "taskmesh-distributed-retry"
        );

        audit.setAction(eventType.name());

        audit.setResourceType("EXECUTION");

        audit.setResourceId(
                execution.getExecutionId().toString()
        );

        audit.setOutcome(AuditOutcome.SUCCESS);

        audit.setDescription(
                "Distributed execution retry lifecycle transition"
        );

        audit.setPreviousState(previous);

        audit.setNewState(snapshot(execution));

        audit.setMetadata(
                Map.of(
                        "jobId",
                        candidate.jobId(),

                        "previousAttemptId",
                        candidate.attemptRowId(),

                        "attemptNumber",
                        candidate.attemptNumber(),

                        "remainingAttempts",
                        ExecutionRetryEligibilityPolicy.remainingAttempts(
                                execution.getAttemptCount(),
                                execution.getMaxRetries()
                        )
                )
        );

        auditWriter.append(audit);

        lifecycleEvents.appendExecution(
                eventType,
                execution,
                now.toInstant()
        );

        entityManager.flush();

        return true;
    }


    /**
     * Finds one specific retry candidate using the
     * complete authoritative ownership predicate.
     *
     * Manual retry must never depend on whether an
     * execution appears within a discovery batch.
     *
     * advance() independently revalidates this
     * candidate under canonical lifecycle locks.
     */
    @Transactional(
            readOnly = true,
            isolation = Isolation.READ_COMMITTED
    )
    public java.util.Optional<Candidate>
    findManualRetryCandidate(
            long executionRowId,
            UUID executionId,
            long expectedVersion
    ) {

        if (executionRowId <= 0

                || executionId == null

                || executionId.equals(new UUID(0L, 0L))

                || expectedVersion < 0) {

            throw new IllegalArgumentException(
                    "Invalid manual retry candidate identity"
            );
        }

        var eligible = queryCandidates(
                ELIGIBLE_SQL + """
                        AND e.id = ?
                        AND e.execution_id = ?
                        AND e.version = ?
                        """,

                executionRowId,
                executionId,
                expectedVersion
        );

        if (eligible.size() > 1) {

            throw new IllegalStateException(
                    "Ambiguous manual retry ownership"
            );
        }

        return eligible.stream().findFirst();
    }

    private List<Candidate> queryCandidates(
            String sql,
            Object... parameters
    ) {

        return jdbc.query(

                sql,

                (rs, rowNumber) -> new Candidate(

                        rs.getLong("execution_row_id"),

                        rs.getObject(
                                "execution_id",
                                UUID.class
                        ),

                        rs.getLong("job_id"),

                        rs.getString("status"),

                        rs.getLong("execution_version"),

                        rs.getInt("attempt_count"),

                        rs.getLong("attempt_row_id"),

                        rs.getLong("attempt_version"),

                        rs.getLong("lease_row_id"),

                        rs.getLong("lease_version"),

                        rs.getObject(
                                "next_retry_at",
                                OffsetDateTime.class
                        )
                ),

                parameters
        );
    }

    private boolean lockOne(
            String sql,
            Object... parameters
    ) {

        return jdbc.queryForList(
                sql,
                Long.class,
                parameters
        ).size() == 1;
    }

    private static Map<String, Object> snapshot(
            JobExecution execution
    ) {

        Map<String, Object> state =
                new LinkedHashMap<>();

        state.put(
                "status",
                execution.getStatus().name()
        );

        state.put(
                "version",
                execution.getVersion()
        );

        state.put(
                "attemptCount",
                execution.getAttemptCount()
        );

        state.put(
                "retryStrategy",
                execution.getRetryStrategy().name()
        );

        state.put(
                "retryDelaySeconds",
                execution.getRetryDelaySeconds()
        );

        state.put(
                "retryMaxDelaySeconds",
                execution.getRetryMaxDelaySeconds()
        );

        state.put(
                "retryJitterPercent",
                execution.getRetryJitterPercent()
        );

        state.put(
                "availableAt",
                execution.getAvailableAt().toString()
        );

        state.put(
                "nextRetryAt",
                execution.getNextRetryAt() == null

                        ? null

                        : execution.getNextRetryAt()
                            .toString()
        );

        state.put(
                "errorMessage",
                execution.getErrorMessage()
        );

        return state;
    }
}
