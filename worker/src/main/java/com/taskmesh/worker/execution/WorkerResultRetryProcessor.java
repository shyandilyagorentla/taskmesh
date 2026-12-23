package com.taskmesh.worker.execution;

import com.taskmesh.common.execution.WorkerExecutionResult;

import java.time.Duration;

import java.util.Comparator;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import java.util.function.Function;
import java.util.function.LongSupplier;

import java.util.stream.Collectors;

public final class WorkerResultRetryProcessor {

    public record RetryState(

            int failures,

            long nextAttemptNanos,

            long lastServed,

            boolean quarantined,

            String reason,

            int httpStatus

    ) {}

    private final WorkerPendingResults pending;

    private final Function<
            WorkerExecutionResult,
            WorkerResultReportingClient.Disposition
    > reporter;

    private final LongSupplier ticker;

    private final int maxBatch;

    private final Map<UUID, RetryState> states =
            new ConcurrentHashMap<>();

    private final AtomicBoolean processing =
            new AtomicBoolean();

    private long sequence;

    public WorkerResultRetryProcessor(
            WorkerPendingResults pending,
            WorkerResultReportingClient client,
            int maxBatch
    ) {

        this(
                pending,
                Objects.requireNonNull(client)::report,
                System::nanoTime,
                maxBatch
        );
    }

    WorkerResultRetryProcessor(
            WorkerPendingResults pending,
            Function<
                    WorkerExecutionResult,
                    WorkerResultReportingClient.Disposition
            > reporter,
            LongSupplier ticker,
            int maxBatch
    ) {

        this.pending = Objects.requireNonNull(pending);

        this.reporter = Objects.requireNonNull(reporter);

        this.ticker = Objects.requireNonNull(ticker);

        if (maxBatch < 1 || maxBatch > 64) {

            throw new IllegalArgumentException(
                    "Result retry batch must be between 1 and 64"
            );
        }

        this.maxBatch = maxBatch;
    }

    public int runPass() {

        if (Thread.currentThread().isInterrupted()
                || !processing.compareAndSet(
                        false,
                        true
                )) {

            return 0;
        }

        try {

            pruneCompletedReports();

            long now = ticker.getAsLong();

            var candidates = pending.readyReports()
                    .stream()
                    .filter(report -> eligible(
                            report.reportId(),
                            now
                    ))
                    .sorted(
                            Comparator.comparingLong(
                                    this::lastServed
                            )
                    )
                    .limit(maxBatch)
                    .toList();

            int processed = 0;

            for (var report : candidates) {

                if (Thread.currentThread()
                        .isInterrupted()) {

                    break;
                }

                process(report);

                processed++;
            }

            return processed;

        } finally {

            processing.set(false);
        }
    }

    private boolean eligible(
            UUID reportId,
            long now
    ) {

        var state = states.get(reportId);

        return state == null

                || (
                        !state.quarantined()

                        && now - state.nextAttemptNanos()
                                >= 0
                );
    }

    private long lastServed(
            WorkerExecutionResult report
    ) {

        var state = states.get(report.reportId());

        return state == null
                ? 0L
                : state.lastServed();
    }

    private void process(
            WorkerExecutionResult report
    ) {

        try {

            var result = pending.tryReport(
                    report.attemptId(),
                    report.reportId(),
                    reporter
            );

            switch (result) {

                case ACKNOWLEDGED, NOT_FOUND ->
                        states.remove(report.reportId());

                case NOT_READY, IN_FLIGHT -> {
                    // Another operation may have
                    // changed the selected entry.
                }
            }

        } catch (
                WorkerResultReportingClient
                        .ReportingException exception
        ) {

            switch (exception.reason()) {

                case RETRIES_EXHAUSTED ->
                        rememberFailure(
                                report,
                                false,
                                exception.reason().name(),
                                exception.httpStatus()
                        );

                case INTERRUPTED -> {

                    rememberFailure(
                            report,
                            false,
                            exception.reason().name(),
                            exception.httpStatus()
                    );

                    Thread.currentThread().interrupt();
                }

                case HTTP_REJECTED,
                     INVALID_ACKNOWLEDGEMENT,
                     INVALID_REPORT,
                     CLOSED ->

                        rememberFailure(
                                report,
                                true,
                                exception.reason().name(),
                                exception.httpStatus()
                        );
            }

        } catch (RuntimeException exception) {

            // Unknown failures must not silently lose
            // a result or create an uncontrolled retry loop.
            rememberFailure(
                    report,
                    true,
                    "UNEXPECTED_REPORTING_FAILURE",
                    0
            );
        }
    }

    private void rememberFailure(
            WorkerExecutionResult report,
            boolean quarantined,
            String reason,
            int httpStatus
    ) {

        var previous = states.get(report.reportId());

        int failures = previous == null
                ? 1
                : (int) Math.min(
                        Integer.MAX_VALUE,
                        (long) previous.failures() + 1L
                );

        long delay = backoff(failures).toNanos();

        long nextAttempt = quarantined
                ? 0L
                : ticker.getAsLong() + delay;

        states.put(
                report.reportId(),
                new RetryState(
                        failures,
                        nextAttempt,
                        ++sequence,
                        quarantined,
                        reason,
                        httpStatus
                )
        );
    }

    static Duration backoff(int failures) {

        if (failures < 1) {

            throw new IllegalArgumentException(
                    "Failure count must be positive"
            );
        }

        long seconds = Math.min(
                30L,
                1L << Math.min(
                        failures - 1,
                        5
                )
        );

        return Duration.ofSeconds(seconds);
    }

    private void pruneCompletedReports() {

        var outstanding = pending.pendingReports()
                .stream()
                .map(WorkerExecutionResult::reportId)
                .collect(Collectors.toSet());

        states.keySet().retainAll(outstanding);
    }

    public Map<UUID, RetryState> retryStates() {

        return Map.copyOf(states);
    }

    public int quarantinedCount() {

        return (int) states.values().stream()
                .filter(RetryState::quarantined)
                .count();
    }

    public boolean isProcessing() {

        return processing.get();
    }
}
