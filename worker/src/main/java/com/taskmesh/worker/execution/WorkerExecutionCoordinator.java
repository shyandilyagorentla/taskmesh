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
import java.util.function.Supplier;

public final class WorkerExecutionCoordinator {

    private static final int MAX_RESULT_BYTES = 1048576;

    private final Object claimAdmissionLock =
            new Object();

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

        return admitAndExecute(
                () -> Optional.of(grant),
                false
        );
    }

    /**
     * Serializes backend claims with local admission.
     *
     * Handler execution takes place outside the
     * admission lock.
     */
    public Optional<WorkerExecutionResult> claimAndExecute(
            Supplier<Optional<WorkerExecutionGrant>> claim
    ) {

        Objects.requireNonNull(claim);

        return admitAndExecute(claim, true);
    }

    private Optional<WorkerExecutionResult> admitAndExecute(
            Supplier<Optional<WorkerExecutionGrant>> source,
            boolean claiming
    ) {

        WorkerExecutionGrant grant;

        WorkerPendingResults.Reservation resultReservation;

        WorkerExecutionEngine.Reservation handlerReservation;

        synchronized (claimAdmissionLock) {

            if (claiming) {

                if (engine.availableSlots() <= 0
                        || pending.snapshot().available() <= 0) {

                    return Optional.empty();
                }
            }

            var offered =
                    Objects.requireNonNull(source.get());

            if (offered.isEmpty()) {

                return Optional.empty();
            }

            grant = offered.orElseThrow();

            var resultSlot = pending.tryReserve(grant);

            if (resultSlot.isEmpty()) {

                return admissionRejected(claiming);
            }

            resultReservation = resultSlot.orElseThrow();

            boolean admitted = false;

            try {

                var handlerSlot = engine.tryReserve();

                if (handlerSlot.isEmpty()) {

                    return admissionRejected(claiming);
                }

                handlerReservation =
                        handlerSlot.orElseThrow();

                admitted = true;

            } finally {

                if (!admitted) {

                    resultReservation.close();
                }
            }
        }

        /*
         * The admission lock has now been released.
         * Other polling lanes may claim available work
         * while this handler executes.
         */
        try (
                var reservation = resultReservation;
                var execution = handlerReservation
        ) {

            UUID reportId = UUID.randomUUID();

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

    private static Optional<WorkerExecutionResult>
    admissionRejected(boolean claiming) {

        if (claiming) {

            /*
             * The backend may already own this execution.
             * Do not request another grant in this cycle.
             * Durable lease recovery remains authoritative.
             */
            throw new IllegalStateException(
                    "Committed execution grant could not be admitted"
            );
        }

        return Optional.empty();
    }

    /**
     * Waits for the currently admitted HTTP claim,
     * if any, to finish its local admission decision.
     */
    public void awaitClaimAdmission() {

        synchronized (claimAdmissionLock) {

            // Acquiring the lock is the admission barrier.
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
