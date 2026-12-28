package com.taskmesh.worker.execution;

import com.taskmesh.common.domain.ExecutionEngine;
import com.taskmesh.common.domain.LogLevel;

import com.taskmesh.common.execution.ExecutionLogSanitizer;
import com.taskmesh.common.execution.StructuredExecutionLog;
import com.taskmesh.common.execution.WorkerExecutionGrant;
import com.taskmesh.common.execution.WorkerExecutionLogReceipt;
import com.taskmesh.common.execution.WorkerExecutionResult;

import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Bounded, in-memory, best-effort execution diagnostics.
 *
 * Each batch contains the start and outcome-ready
 * diagnostics for one completed distributed attempt.
 *
 * The result-reporting pipeline is independent of
 * this buffer. Buffer exhaustion never reserves
 * or consumes execution/result capacity.
 *
 * Delivery must use a single consumer and preserve
 * the original batch until acknowledgment.
 */
public final class WorkerExecutionLogBuffer {

    public static final int MAX_CAPACITY = 256;

    private static final String SOURCE =
            "worker.execution";

    private final int capacity;

    private final ArrayDeque<Batch> batches =
            new ArrayDeque<>();

    private long droppedBatches;

    public WorkerExecutionLogBuffer(int capacity) {

        if (capacity < 1 || capacity > MAX_CAPACITY) {

            throw new IllegalArgumentException(
                    "Invalid worker log buffer capacity"
            );
        }

        this.capacity = capacity;
    }

    /**
     * Internal transport candidate.
     *
     * No raw grant payload or handler result is retained.
     * The backend must independently authenticate and
     * validate all ownership metadata before persistence.
     */
    public record Batch(

            UUID batchId,

            UUID assignmentEventId,

            UUID executionId,

            long jobId,

            long attemptId,

            int attemptNumber,

            String workerId,

            UUID workerInstanceId,

            long fencingToken,

            long executionVersion,

            List<StructuredExecutionLog> logs

    ) {

        public Batch {

            logs = List.copyOf(logs);
        }

        public WorkerExecutionLogReceipt receipt() {

            return new WorkerExecutionLogReceipt(
                    batchId,
                    assignmentEventId,
                    executionId,
                    jobId,
                    attemptId,
                    attemptNumber,
                    workerId,
                    workerInstanceId,
                    fencingToken,
                    executionVersion
            );
        }
    }

    public record Snapshot(

            int capacity,

            int pendingBatches,

            long droppedBatches

    ) {

        public int available() {

            return capacity - pendingBatches;
        }

        public boolean empty() {

            return pendingBatches == 0;
        }
    }

    /**
     * Atomically collect a complete attempt batch.
     *
     * Returns false when the buffer is full.
     */
    public synchronized boolean offer(

            WorkerExecutionGrant grant,

            WorkerExecutionResult result

    ) {

        Objects.requireNonNull(grant);
        Objects.requireNonNull(result);

        if (!result.matchesGrant(grant)) {

            throw new IllegalArgumentException(
                    "Log result does not match execution grant"
            );
        }

        if (batches.size() >= capacity) {

            if (droppedBatches < Long.MAX_VALUE) {

                droppedBatches++;
            }

            return false;
        }

        Map<String, Object> startedContext =
                baseContext(grant);

        startedContext.put(
                "event",
                "ATTEMPT_STARTED"
        );

        StructuredExecutionLog started =
                ExecutionLogSanitizer.create(

                        grant.executionId(),

                        ExecutionEngine.DISTRIBUTED,

                        grant.attemptId(),

                        grant.attemptNumber(),

                        null,

                        LogLevel.INFO,

                        SOURCE,

                        "Distributed execution attempt started",

                        startedContext,

                        grant.startedAt()
                );

        Map<String, Object> finishedContext =
                baseContext(grant);

        finishedContext.put(
                "event",
                "ATTEMPT_OUTCOME_READY"
        );

        finishedContext.put(
                "reportedOutcome",
                result.status().name()
        );

        LogLevel level = LogLevel.INFO;

        if (!result.successful()) {

            var code = result.outcome().errorCode();

            finishedContext.put(
                    "errorCode",
                    code.name()
            );

            level = switch (code) {

                case TIMED_OUT, CANCELLED -> LogLevel.WARN;

                default -> LogLevel.ERROR;
            };
        }

        StructuredExecutionLog finished =
                ExecutionLogSanitizer.create(

                        grant.executionId(),

                        ExecutionEngine.DISTRIBUTED,

                        grant.attemptId(),

                        grant.attemptNumber(),

                        null,

                        level,

                        SOURCE,

                        "Distributed attempt outcome ready",

                        finishedContext,

                        result.finishedAt()
                );

        var receipt = new WorkerExecutionLogReceipt(
                UUID.randomUUID(),
                grant.assignmentEventId(),
                grant.executionId(),
                grant.jobId(),
                grant.attemptId(),
                grant.attemptNumber(),
                grant.workerId(),
                grant.workerInstanceId(),
                grant.fencingToken(),
                grant.executionVersion()
        );

        started = withCanonicalIdentity(
                started,
                receipt.logId(
                        WorkerExecutionLogReceipt.Event.ATTEMPT_STARTED
                )
        );

        finished = withCanonicalIdentity(
                finished,
                receipt.logId(
                        WorkerExecutionLogReceipt.Event.ATTEMPT_OUTCOME_READY
                )
        );

        Batch batch = new Batch(

                receipt.batchId(),

                grant.assignmentEventId(),

                grant.executionId(),

                grant.jobId(),

                grant.attemptId(),

                grant.attemptNumber(),

                grant.workerId(),

                grant.workerInstanceId(),

                grant.fencingToken(),

                grant.executionVersion(),

                List.of(started, finished)
        );

        batches.addLast(batch);

        return true;
    }

    private static StructuredExecutionLog withCanonicalIdentity(

            StructuredExecutionLog log,

            UUID logId

    ) {

        return new StructuredExecutionLog(
                logId,
                log.executionId(),
                log.engine(),
                log.attemptId(),
                log.attemptNumber(),
                log.correlationId(),
                log.level(),
                log.source(),
                log.message(),
                log.context(),
                log.loggedAt()
        );
    }

    private static Map<String, Object> baseContext(
            WorkerExecutionGrant grant
    ) {

        Map<String, Object> context =
                new LinkedHashMap<>();

        context.put("engine", "DISTRIBUTED");

        context.put("jobId", grant.jobId());

        context.put("jobType", grant.jobType().name());

        context.put(
                "attemptNumber",
                grant.attemptNumber()
        );

        return context;
    }

    /**
     * Non-destructive read.
     *
     * Delivery retries receive the same batch ID
     * and the same immutable log records.
     */
    public synchronized Optional<Batch> peek() {

        return Optional.ofNullable(
                batches.peekFirst()
        );
    }

    /**
     * Remove only the current head batch after the
     * transport has confirmed its durable receipt.
     *
     * Stale or unrelated acknowledgments have no effect.
     */
    public synchronized boolean acknowledge(
            UUID batchId
    ) {

        Batch head = batches.peekFirst();

        if (head == null
                || !head.batchId().equals(batchId)) {

            return false;
        }

        batches.removeFirst();

        return true;
    }

    /**
     * Terminal diagnostic loss, distinct from a
     * durable acknowledgment.
     *
     * The dropped counter includes both collection
     * overflow and permanently failed deliveries.
     */
    public synchronized boolean discard(UUID batchId) {

        if (!acknowledge(batchId)) {

            return false;
        }

        if (droppedBatches < Long.MAX_VALUE) {

            droppedBatches++;
        }

        return true;
    }

    public synchronized Snapshot snapshot() {

        return new Snapshot(

                capacity,

                batches.size(),

                droppedBatches
        );
    }
}
