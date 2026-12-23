package com.taskmesh.backend.assignment;

import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.EventJsonCodec;
import com.taskmesh.common.event.ExecutionAssignmentEvent;
import com.taskmesh.common.event.ExecutionAssignmentPayload;
import com.taskmesh.common.event.KafkaTopic;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.util.Objects;
import java.util.UUID;

@Service
public class AssignmentReceiptService {

    public enum Disposition {
        DURABLY_QUEUED,
        DURABLE_DUPLICATE,
        OBSOLETE_CONFIRMED
    }

    public static final class ReceiptConflictException
            extends RuntimeException {

        public ReceiptConflictException(String message) {
            super(message);
        }
    }

    public static final class ReceiptRetryableException
            extends RuntimeException {

        public ReceiptRetryableException(String message) {
            super(message);
        }
    }

    private record Worker(
            UUID instanceId,
            String status,
            boolean supported
    ) {}

    private record Execution(
            long jobId,
            String jobType,
            String status,
            long version,
            boolean due,
            boolean attemptsRemaining
    ) {}

    private final JdbcTemplate jdbc;

    private final EventJsonCodec codec =
            new EventJsonCodec();

    public AssignmentReceiptService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Disposition receive(
            String authenticatedWorkerId,
            String topic,
            String partitionKey,
            int partition,
            long offset,
            String json
    ) {

        if (!KafkaTopic.ASSIGNMENTS.topicName().equals(topic)
                || partition < 0
                || offset < 0) {

            throw new IllegalArgumentException(
                    "Invalid assignment delivery metadata"
            );
        }

        EventEnvelope event = codec.decode(
                topic,
                partitionKey,
                json
        );

        ExecutionAssignmentPayload assignment =
                ExecutionAssignmentEvent.fromEnvelope(event);

        if (!assignment.workerId().equals(
                authenticatedWorkerId
        )) {

            throw new SecurityException(
                    "Assignment worker identity mismatch"
            );
        }

        // Serialize receipt processing with worker
        // readiness, retirement and replacement.
        Worker worker = lockWorker(assignment);

        if (!worker.instanceId().equals(
                assignment.workerInstanceId()
        )) {

            throw new ReceiptConflictException(
                    "Stale worker instance"
            );
        }

        if (!worker.status().equals("ONLINE")
                && !worker.status().equals("BUSY")) {

            throw new ReceiptRetryableException(
                    "Worker is not ready"
            );
        }

        verifyOffset(
                assignment.workerId(),
                partition,
                offset,
                event.eventId()
        );

        // Duplicate receipts remain valid even when
        // execution state has advanced since receipt.
        if (verifyExistingEvent(event, assignment)) {

            return Disposition.DURABLE_DUPLICATE;
        }

        String obsoleteReason = classify(
                worker,
                assignment
        );

        String status = obsoleteReason == null
                ? "PENDING"
                : "OBSOLETE";

        int inserted = jdbc.update(
                """
                INSERT INTO worker_assignment_inbox (
                    event_id,
                    event_version,
                    execution_id,
                    job_id,
                    worker_id,
                    worker_instance_id,
                    job_type,
                    expected_execution_version,
                    correlation_id,
                    causation_id,
                    occurred_at,
                    kafka_partition,
                    kafka_offset,
                    status,
                    obsolete_reason
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?
                )
                ON CONFLICT DO NOTHING
                """,
                event.eventId(),
                event.eventVersion(),
                assignment.executionId(),
                assignment.jobId(),
                assignment.workerId(),
                assignment.workerInstanceId(),
                assignment.jobType().name(),
                assignment.expectedExecutionVersion(),
                event.correlationId(),
                event.causationId(),
                Timestamp.from(event.occurredAt()),
                partition,
                offset,
                status,
                obsoleteReason
        );

        if (inserted == 0) {

            // Also handles concurrent attempts involving
            // the same global event UUID.
            verifyOffset(
                    assignment.workerId(),
                    partition,
                    offset,
                    event.eventId()
            );

            if (!verifyExistingEvent(event, assignment)) {

                throw new ReceiptConflictException(
                        "Assignment receipt conflict"
                );
            }

            return Disposition.DURABLE_DUPLICATE;
        }

        return obsoleteReason == null
                ? Disposition.DURABLY_QUEUED
                : Disposition.OBSOLETE_CONFIRMED;
    }

    private Worker lockWorker(
            ExecutionAssignmentPayload assignment
    ) {

        var rows = jdbc.query(
                """
                SELECT instance_id,
                       status,
                       jsonb_exists(
                           supported_job_types,
                           ?
                       ) AS supported
                FROM workers
                WHERE worker_id = ?
                FOR UPDATE
                """,
                (rs, number) -> new Worker(
                        rs.getObject(
                                "instance_id",
                                UUID.class
                        ),
                        rs.getString("status"),
                        rs.getBoolean("supported")
                ),
                assignment.jobType().name(),
                assignment.workerId()
        );

        if (rows.size() != 1) {

            throw new ReceiptConflictException(
                    "Worker registration not found"
            );
        }

        return rows.getFirst();
    }

    private String classify(
            Worker worker,
            ExecutionAssignmentPayload assignment
    ) {

        // Preserve parent-job-before-execution
        // lock ordering used by the existing backend.
        var jobs = jdbc.query(
                """
                SELECT status
                FROM jobs
                WHERE id = ?
                FOR UPDATE
                """,
                (rs, number) -> rs.getString("status"),
                assignment.jobId()
        );

        var executions = jdbc.query(
                """
                SELECT job_id,
                       job_type,
                       status,
                       version,
                       available_at <= clock_timestamp() AS due,
                       attempt_count < max_retries + 1
                           AS attempts_remaining
                FROM job_executions
                WHERE execution_id = ?
                FOR UPDATE
                """,
                (rs, number) -> new Execution(
                        rs.getLong("job_id"),
                        rs.getString("job_type"),
                        rs.getString("status"),
                        rs.getLong("version"),
                        rs.getBoolean("due"),
                        rs.getBoolean("attempts_remaining")
                ),
                assignment.executionId()
        );

        if (executions.isEmpty()) {
            return "EXECUTION_MISSING";
        }

        Execution execution = executions.getFirst();

        if (execution.jobId() != assignment.jobId()
                || !execution.jobType().equals(
                        assignment.jobType().name()
                )) {

            throw new ReceiptConflictException(
                    "Assignment execution identity mismatch"
            );
        }

        if (execution.version()
                > assignment.expectedExecutionVersion()) {

            return "EXECUTION_VERSION_ADVANCED";
        }

        if (execution.version()
                < assignment.expectedExecutionVersion()) {

            throw new ReceiptRetryableException(
                    "Expected execution version not yet available"
            );
        }

        if (!execution.status().equals("QUEUED")) {

            return "EXECUTION_NOT_QUEUED";
        }

        if (jobs.size() != 1) {

            throw new ReceiptConflictException(
                    "Execution parent job not found"
            );
        }

        if (jobs.getFirst().equals("ARCHIVED")) {

            return "JOB_ARCHIVED";
        }

        if (!jobs.getFirst().equals("ACTIVE")
                || !execution.due()) {

            throw new ReceiptRetryableException(
                    "Execution not currently dispatchable"
            );
        }

        if (!execution.attemptsRemaining()) {

            return "ATTEMPTS_EXHAUSTED";
        }

        if (!worker.supported()) {

            return "WORKER_CAPABILITY_MISMATCH";
        }

        return null;
    }

    private void verifyOffset(
            String workerId,
            int partition,
            long offset,
            UUID eventId
    ) {

        var existing = jdbc.query(
                """
                SELECT event_id
                FROM worker_assignment_inbox
                WHERE worker_id = ?
                  AND kafka_partition = ?
                  AND kafka_offset = ?
                """,
                (rs, number) ->
                        rs.getObject("event_id", UUID.class),
                workerId,
                partition,
                offset
        );

        if (!existing.isEmpty()
                && !eventId.equals(existing.getFirst())) {

            throw new ReceiptConflictException(
                    "Kafka offset belongs to another event"
            );
        }
    }

    private boolean verifyExistingEvent(
            EventEnvelope event,
            ExecutionAssignmentPayload assignment
    ) {

        var matches = jdbc.query(
                """
                SELECT (
                    event_version = ?
                    AND execution_id = ?
                    AND job_id = ?
                    AND worker_id = ?
                    AND worker_instance_id = ?
                    AND job_type = ?
                    AND expected_execution_version = ?
                    AND correlation_id = ?
                    AND causation_id IS NOT DISTINCT FROM
                        CAST(? AS uuid)
                    AND occurred_at = ?
                ) AS identity_matches
                FROM worker_assignment_inbox
                WHERE event_id = ?
                """,
                (rs, number) ->
                        rs.getBoolean("identity_matches"),
                event.eventVersion(),
                assignment.executionId(),
                assignment.jobId(),
                assignment.workerId(),
                assignment.workerInstanceId(),
                assignment.jobType().name(),
                assignment.expectedExecutionVersion(),
                event.correlationId(),
                event.causationId(),
                Timestamp.from(event.occurredAt()),
                event.eventId()
        );

        if (matches.isEmpty()) {
            return false;
        }

        if (!Boolean.TRUE.equals(matches.getFirst())) {

            throw new ReceiptConflictException(
                    "Conflicting assignment event identity"
            );
        }

        return true;
    }
}
