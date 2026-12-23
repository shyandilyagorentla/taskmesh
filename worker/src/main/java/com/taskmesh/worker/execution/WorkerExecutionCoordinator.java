package com.taskmesh.worker.execution;

import com.taskmesh.common.execution.HandlerExecutionOutcome;
import com.taskmesh.common.execution.JobHandlerException;
import com.taskmesh.common.execution.WorkerExecutionGrant;
import com.taskmesh.common.execution.WorkerExecutionResult;
import com.taskmesh.common.execution.WorkerExecutionResultCodec;

import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;

import java.time.Clock;
import java.time.Instant;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import java.util.function.Function;

public final class WorkerExecutionCoordinator {

    private static final int MAX_RESULT_BYTES = 1048576;

    private final WorkerExecutionEngine engine;

    private final WorkerPendingResults pending;

    private final Function<
            WorkerExecutionResult,
            WorkerResultReportingClient.Disposition
    > reporter;

    private final Clock clock;

    private final WorkerExecutionResultCodec codec =
            new WorkerExecutionResultCodec();

    private final JsonMapper mapper =
            JsonMapper.builder().build();

    public WorkerExecutionCoordinator(
            WorkerExecutionEngine engine,
            WorkerPendingResults pending,
            WorkerResultReportingClient client
    ) {

        this(
                engine,
                pending,
                Objects.requireNonNull(client)::report,
                Clock.systemUTC()
        );
    }

    WorkerExecutionCoordinator(
            WorkerExecutionEngine engine,
            WorkerPendingResults pending,
            Function<
                    WorkerExecutionResult,
                    WorkerResultReportingClient.Disposition
            > reporter,
            Clock clock
    ) {

        this.engine = Objects.requireNonNull(engine);

        this.pending = Objects.requireNonNull(pending);

        this.reporter = Objects.requireNonNull(reporter);

        this.clock = Objects.requireNonNull(clock);
    }

    public Optional<WorkerExecutionResult> execute(
            WorkerExecutionGrant grant
    ) {

        Objects.requireNonNull(grant);

        var resultSlot = pending.tryReserve(grant);

        if (resultSlot.isEmpty()) {

            return Optional.empty();
        }

        try (var reservation = resultSlot.orElseThrow()) {

            var handlerSlot = engine.tryReserve();

            if (handlerSlot.isEmpty()) {

                return Optional.empty();
            }

            try (var execution = handlerSlot.orElseThrow()) {

                UUID reportId = UUID.randomUUID();

                // Validate that the grant can be represented
                // on the reporting wire before invoking work.
                codec.encode(
                        WorkerExecutionResult.fromGrant(
                                reportId,
                                grant,
                                grant.startedAt(),
                                rejectedPayload()
                        )
                );

                HandlerExecutionOutcome outcome =
                        engine.execute(
                                grant,
                                execution
                        );

                Instant finishedAt = clock.instant();

                // Protect against backward wall-clock movement.
                if (finishedAt.isBefore(grant.startedAt())) {

                    finishedAt = grant.startedAt();
                }

                WorkerExecutionResult result =
                        createReport(
                                reportId,
                                grant,
                                finishedAt,
                                outcome
                        );

                reservation.complete(
                        result,
                        execution.released()
                );

                return Optional.of(result);
            }
        }
    }

    public WorkerPendingResults.ReportAttempt tryReport(
            long attemptId
    ) {

        return pending.tryReport(
                attemptId,
                reporter
        );
    }

    public List<WorkerExecutionResult> readyReports() {

        return pending.readyReports();
    }

    public WorkerPendingResults.Snapshot snapshot() {

        return pending.snapshot();
    }

    public void stopAdmission() {

        pending.stopAdmission();
    }

    private WorkerExecutionResult createReport(
            UUID reportId,
            WorkerExecutionGrant grant,
            Instant finishedAt,
            HandlerExecutionOutcome outcome
    ) {

        var candidate = WorkerExecutionResult.fromGrant(
                reportId,
                grant,
                finishedAt,
                outcome
        );

        if (isReportable(candidate)) {

            return candidate;
        }

        // Do not retry execution solely because
        // its output cannot be safely reported.
        var fallback = WorkerExecutionResult.fromGrant(
                reportId,
                grant,
                finishedAt,
                rejectedPayload()
        );

        codec.encode(fallback);

        return fallback;
    }

    private boolean isReportable(
            WorkerExecutionResult report
    ) {

        try {

            var outcome = report.outcome();

            if (outcome.successful()) {

                var output = outcome.result().output();

                if (!containsValidText(output)) {

                    return false;
                }

                if (mapper.writeValueAsBytes(output).length
                        > MAX_RESULT_BYTES) {

                    return false;
                }

            } else if (!validText(
                    outcome.errorMessage()
            )) {

                return false;
            }

            codec.encode(report);

            return true;

        } catch (RuntimeException exception) {

            return false;
        }
    }

    private static HandlerExecutionOutcome rejectedPayload() {

        return HandlerExecutionOutcome.failure(
                JobHandlerException.Code.PERMANENT_FAILURE,
                "Result payload rejected"
        );
    }

    private static boolean containsValidText(
            Object value
    ) {

        if (value instanceof String text) {

            return validText(text);
        }

        if (value instanceof Map<?, ?> map) {

            for (var entry : map.entrySet()) {

                if (!(entry.getKey() instanceof String key)
                        || !validText(key)
                        || !containsValidText(
                                entry.getValue()
                        )) {

                    return false;
                }
            }
        }

        if (value instanceof List<?> list) {

            for (Object element : list) {

                if (!containsValidText(element)) {

                    return false;
                }
            }
        }

        return true;
    }

    private static boolean validText(String value) {

        return value != null
                && value.indexOf(0) < 0
                && StandardCharsets.UTF_8
                        .newEncoder()
                        .canEncode(value);
    }
}
