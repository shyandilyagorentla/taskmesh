package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.ExecutionEngine;
import com.taskmesh.common.domain.LogLevel;

import com.taskmesh.common.execution.ExecutionLogSanitizer;
import com.taskmesh.common.execution.HandlerExecutionOutcome;

import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Isolated persistence boundary for local execution
 * diagnostics.
 *
 * Call only after the corresponding execution claim
 * or outcome has been committed.
 *
 * Never pass raw job payloads, result payloads or
 * arbitrary exception messages into persisted logs.
 */
@Service
public class LocalExecutionLogRecorder {

    private static final String SOURCE =
            "backend.local-executor";

    private final ExecutionLogService appendService;

    public LocalExecutionLogRecorder(
            ExecutionLogService appendService
    ) {

        this.appendService =
                Objects.requireNonNull(appendService);
    }

    @Transactional(
            propagation = Propagation.REQUIRES_NEW,
            isolation = Isolation.READ_COMMITTED,
            timeout = 3
    )
    public ExecutionLogService.AppendResult recordStarted(
            ExecutionLifecycleService.ClaimedExecution claim
    ) {

        Objects.requireNonNull(claim);

        Map<String, Object> context =
                baseContext(claim);

        context.put("event", "ATTEMPT_STARTED");

        return append(

                claim,

                LogLevel.INFO,

                "Local execution attempt started",

                context,

                claim.startedAt()
        );
    }

    @Transactional(
            propagation = Propagation.REQUIRES_NEW,
            isolation = Isolation.READ_COMMITTED,
            timeout = 3
    )
    public ExecutionLogService.AppendResult recordCommittedOutcome(

            ExecutionLifecycleService.ClaimedExecution claim,

            HandlerExecutionOutcome outcome,

            Instant finishedAt

    ) {

        Objects.requireNonNull(claim);
        Objects.requireNonNull(outcome);
        Objects.requireNonNull(finishedAt);

        Map<String, Object> context =
                baseContext(claim);

        context.put(
                "event",
                "ATTEMPT_OUTCOME_COMMITTED"
        );

        /*
         * Handler outcome is diagnostic information.
         * The durable execution status may differ
         * because of cancellation or retry policy.
         */
        context.put(
                "handlerOutcome",
                outcome.status().name()
        );

        LogLevel level;

        if (outcome.successful()) {

            level = LogLevel.INFO;

        } else {

            context.put(
                    "errorCode",
                    outcome.errorCode().name()
            );

            level = switch (outcome.errorCode()) {

                case TIMED_OUT, CANCELLED -> LogLevel.WARN;

                default -> LogLevel.ERROR;
            };
        }

        Instant timestamp = finishedAt.isBefore(
                claim.startedAt()
        )

                ? claim.startedAt()

                : finishedAt;

        return append(

                claim,

                level,

                "Local attempt outcome committed",

                context,

                timestamp
        );
    }

    private Map<String, Object> baseContext(
            ExecutionLifecycleService.ClaimedExecution claim
    ) {

        Map<String, Object> context =
                new LinkedHashMap<>();

        context.put(
                "engine",
                ExecutionEngine.LOCAL.name()
        );

        context.put(
                "jobId",
                claim.jobId()
        );

        context.put(
                "jobType",
                claim.jobType().name()
        );

        context.put(
                "attemptNumber",
                claim.attemptNumber()
        );

        return context;
    }

    private ExecutionLogService.AppendResult append(

            ExecutionLifecycleService.ClaimedExecution claim,

            LogLevel level,

            String message,

            Map<String, Object> context,

            Instant timestamp

    ) {

        var entry = ExecutionLogSanitizer.create(

                claim.executionId(),

                ExecutionEngine.LOCAL,

                null,

                claim.attemptNumber(),

                null,

                level,

                SOURCE,

                message,

                context,

                timestamp
        );

        return appendService.append(

                new ExecutionLogService.AppendRequest(

                        entry.logId(),

                        entry.executionId(),

                        entry.attemptId(),

                        entry.level(),

                        entry.source(),

                        entry.message(),

                        entry.context(),

                        entry.correlationId(),

                        entry.loggedAt()
                )
        );
    }
}
