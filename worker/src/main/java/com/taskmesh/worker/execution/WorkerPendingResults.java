package com.taskmesh.worker.execution;

import com.taskmesh.common.execution.WorkerExecutionGrant;
import com.taskmesh.common.execution.WorkerExecutionResult;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import java.util.function.Function;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

public final class WorkerPendingResults {

    public enum ReportAttempt {

        NOT_FOUND,
        NOT_READY,
        IN_FLIGHT,
        ACKNOWLEDGED
    }

    public record Snapshot(

            int capacity,

            int occupied,

            int reserved,

            int pending,

            int inFlight,

            boolean accepting

    ) {

        public boolean drained() {

            return occupied == 0;
        }

        public int available() {

            return accepting
                    ? capacity - occupied
                    : 0;
        }
    }

    private static final class Entry {

        private final WorkerExecutionGrant grant;

        private WorkerExecutionResult report;

        private boolean inFlight;

        private boolean ready;

        private Entry(WorkerExecutionGrant grant) {

            this.grant = grant;
        }
    }

    private final Object lock = new Object();

    private final int capacity;

    private final Map<Long, Entry> entries =
            new LinkedHashMap<>();

    private boolean accepting = true;

    public WorkerPendingResults(int capacity) {

        if (capacity < 1 || capacity > 1024) {

            throw new IllegalArgumentException(
                    "Pending result capacity must be between 1 and 1024"
            );
        }

        this.capacity = capacity;
    }

    public Optional<Reservation> tryReserve(
            WorkerExecutionGrant grant
    ) {

        Objects.requireNonNull(grant);

        synchronized (lock) {

            if (!accepting
                    || entries.size() >= capacity
                    || entries.containsKey(
                            grant.attemptId()
                    )) {

                return Optional.empty();
            }

            Entry entry = new Entry(grant);

            entries.put(
                    grant.attemptId(),
                    entry
            );

            return Optional.of(
                    new Reservation(entry)
            );
        }
    }

    public final class Reservation
            implements AutoCloseable {

        private final Entry entry;

        private Reservation(Entry entry) {

            this.entry = entry;
        }

        public void complete(
                WorkerExecutionResult report
        ) {

            complete(
                    report,
                    CompletableFuture.completedFuture(null)
            );
        }

        public void complete(
                WorkerExecutionResult report,
                CompletionStage<Void> physicalRelease
        ) {

            Objects.requireNonNull(report);
            Objects.requireNonNull(physicalRelease);

            synchronized (lock) {

                if (entries.get(
                        entry.grant.attemptId()
                ) != entry) {

                    throw new IllegalStateException(
                            "Result reservation is no longer active"
                    );
                }

                if (entry.report != null) {

                    throw new IllegalStateException(
                            "Result reservation already completed"
                    );
                }

                if (!report.matchesGrant(entry.grant)) {

                    throw new IllegalArgumentException(
                            "Result does not match reserved execution grant"
                    );
                }

                boolean duplicateReportId =
                        entries.values().stream()
                                .anyMatch(existing ->
                                        existing.report != null

                                        && existing.report
                                                .reportId()
                                                .equals(
                                                        report.reportId()
                                                )
                                );

                if (duplicateReportId) {

                    throw new IllegalArgumentException(
                            "Duplicate pending report identity"
                    );
                }

                entry.report = report;
            }

            physicalRelease.thenRun(() -> {

                synchronized (lock) {

                    if (entries.get(
                            entry.grant.attemptId()
                    ) == entry) {

                        entry.ready = true;
                    }
                }
            });
        }

        @Override
        public void close() {

            synchronized (lock) {

                // Only an unused reservation may be released.
                // Completed reports must survive caller closure.
                if (entry.report == null) {

                    entries.remove(
                            entry.grant.attemptId(),
                            entry
                    );
                }
            }
        }
    }

    public ReportAttempt tryReport(
            long attemptId,
            Function<
                    WorkerExecutionResult,
                    WorkerResultReportingClient.Disposition
            > reporter
    ) {

        return tryReport(
                attemptId,
                null,
                reporter
        );
    }

    ReportAttempt tryReport(
            long attemptId,
            UUID expectedReportId,
            Function<
                    WorkerExecutionResult,
                    WorkerResultReportingClient.Disposition
            > reporter
    ) {

        Objects.requireNonNull(reporter);

        Entry entry;

        WorkerExecutionResult report;

        synchronized (lock) {

            entry = entries.get(attemptId);

            if (entry == null) {

                return ReportAttempt.NOT_FOUND;
            }

            if (entry.report == null || !entry.ready) {

                return ReportAttempt.NOT_READY;
            }

            if (expectedReportId != null
                    && !expectedReportId.equals(
                            entry.report.reportId()
                    )) {

                return ReportAttempt.NOT_FOUND;
            }

            if (entry.inFlight) {

                return ReportAttempt.IN_FLIGHT;
            }

            entry.inFlight = true;

            report = entry.report;
        }

        boolean acknowledged = false;

        try {

            // Never hold the buffer lock during network I/O.
            var disposition = reporter.apply(report);

            if (disposition == null) {

                throw new IllegalStateException(
                        "Missing durable result acknowledgement"
                );
            }

            acknowledged = switch (disposition) {

                case DURABLY_RECEIVED,
                     DURABLE_DUPLICATE -> true;
            };

            return ReportAttempt.ACKNOWLEDGED;

        } finally {

            synchronized (lock) {

                if (acknowledged) {

                    entries.remove(
                            attemptId,
                            entry
                    );

                } else {

                    // Preserve the original result for retry.
                    entry.inFlight = false;
                }
            }
        }
    }

    public List<WorkerExecutionResult> pendingReports() {

        synchronized (lock) {

            return entries.values().stream()
                    .map(entry -> entry.report)
                    .filter(Objects::nonNull)
                    .toList();
        }
    }

    public List<WorkerExecutionResult> readyReports() {

        synchronized (lock) {

            return entries.values().stream()
                    .filter(entry ->
                            entry.report != null
                                    && entry.ready
                                    && !entry.inFlight
                    )
                    .map(entry -> entry.report)
                    .toList();
        }
    }

    public Snapshot snapshot() {

        synchronized (lock) {

            int reserved = 0;

            int pending = 0;

            int inFlight = 0;

            for (Entry entry : entries.values()) {

                if (entry.report == null) {

                    reserved++;

                } else {

                    pending++;
                }

                if (entry.inFlight) {

                    inFlight++;
                }
            }

            return new Snapshot(
                    capacity,
                    entries.size(),
                    reserved,
                    pending,
                    inFlight,
                    accepting
            );
        }
    }

    public void stopAdmission() {

        synchronized (lock) {

            accepting = false;
        }
    }

    public boolean isDrained() {

        synchronized (lock) {

            return entries.isEmpty();
        }
    }
}
