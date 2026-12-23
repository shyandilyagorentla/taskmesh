package com.taskmesh.worker.execution;

import com.taskmesh.common.execution.BoundedHandlerExecutor;
import com.taskmesh.common.execution.ExecutionControl;
import com.taskmesh.common.execution.HandlerExecutionOutcome;
import com.taskmesh.common.execution.JobExecutionContext;
import com.taskmesh.common.execution.JobHandlerRegistry;
import com.taskmesh.common.execution.WorkerExecutionGrant;

import java.time.Clock;
import java.time.Instant;
import java.time.Duration;

import java.util.Comparator;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

public final class WorkerExecutionEngine
        implements AutoCloseable {

    public enum RejectionReason {

        WRONG_WORKER_INSTANCE,
        GRANT_NOT_YET_VALID,
        LEASE_EXPIRED,
        EXECUTION_DEADLINE_EXPIRED,
        UNSUPPORTED_JOB_TYPE,
        EXECUTION_ALREADY_ACTIVE,
        ENGINE_SHUTDOWN
    }

    public static final class GrantRejectedException
            extends RuntimeException {

        private final RejectionReason reason;

        public GrantRejectedException(
                RejectionReason reason
        ) {

            super(
                    "Execution grant rejected: "
                            + reason.name()
            );

            this.reason = reason;
        }

        public RejectionReason reason() {

            return reason;
        }
    }

    public record ActiveExecution(

            UUID assignmentEventId,

            UUID executionId,

            long jobId,

            long attemptId,

            int attemptNumber,

            long fencingToken,

            Instant startedAt,

            Instant effectiveDeadline,

            boolean externalCancellationRequested

    ) {}

    private record ActiveEntry(

            WorkerExecutionGrant grant,

            ExecutionControl control,

            AtomicBoolean cancellationRequested

    ) {

        private ActiveEntry(
                WorkerExecutionGrant grant,
                ExecutionControl control
        ) {

            this(
                    grant,
                    control,
                    new AtomicBoolean(false)
            );
        }

        private void cancel() {

            cancellationRequested.set(true);

            control.cancel();
        }

        private ActiveExecution snapshot() {

            return new ActiveExecution(
                    grant.assignmentEventId(),
                    grant.executionId(),
                    grant.jobId(),
                    grant.attemptId(),
                    grant.attemptNumber(),
                    grant.fencingToken(),
                    grant.startedAt(),
                    grant.effectiveDeadline(),
                    cancellationRequested.get()
            );
        }
    }

    private final String workerId;

    private final UUID instanceId;

    private final JobHandlerRegistry registry;

    private final BoundedHandlerExecutor executor;

    private final Clock clock;

    private final Object admissionLock = new Object();

    private final Set<Reservation> reservations =
            new HashSet<>();

    private volatile boolean accepting = true;

    public enum ShutdownResult {

        DRAINED,
        CANCELLED_AND_DRAINED,
        INCOMPLETE,
        INTERRUPTED;

        public boolean clean() {

            return this == DRAINED
                    || this == CANCELLED_AND_DRAINED;
        }
    }

    private final ConcurrentHashMap<UUID, ActiveEntry> active =
            new ConcurrentHashMap<>();

    public WorkerExecutionEngine(
            String workerId,
            UUID instanceId,
            int maxConcurrentJobs,
            JobHandlerRegistry registry
    ) {

        this(
                workerId,
                instanceId,
                maxConcurrentJobs,
                registry,
                Clock.systemUTC()
        );
    }

    WorkerExecutionEngine(
            String workerId,
            UUID instanceId,
            int maxConcurrentJobs,
            JobHandlerRegistry registry,
            Clock clock
    ) {

        if (workerId == null
                || !workerId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )) {

            throw new IllegalArgumentException(
                    "Invalid execution engine worker ID"
            );
        }

        this.workerId = workerId;

        this.instanceId =
                Objects.requireNonNull(instanceId);

        if (instanceId.equals(new UUID(0L, 0L))) {

            throw new IllegalArgumentException(
                    "Invalid execution engine instance ID"
            );
        }

        this.registry =
                Objects.requireNonNull(registry);

        this.clock =
                Objects.requireNonNull(clock);

        this.executor = new BoundedHandlerExecutor(
                registry,
                maxConcurrentJobs,
                "Worker execution capacity unavailable"
        );
    }

    public Optional<Reservation> tryReserve() {

        synchronized (admissionLock) {

            if (!accepting) {

                return Optional.empty();
            }

            var available = executor.tryReserve();

            if (available.isEmpty()) {

                return Optional.empty();
            }

            var reservation = new Reservation(
                    available.orElseThrow()
            );

            reservations.add(reservation);

            reservation.delegate.released()
                    .thenRun(() -> {

                        synchronized (admissionLock) {

                            reservations.remove(reservation);

                            admissionLock.notifyAll();
                        }
                    });

            return Optional.of(reservation);
        }
    }

    public final class Reservation
            implements AutoCloseable {

        public java.util.concurrent.CompletionStage<Void> released() {

            return delegate.released();
        }


        private final WorkerExecutionEngine owner =
                WorkerExecutionEngine.this;

        private final BoundedHandlerExecutor.Reservation delegate;

        private boolean used;

        private boolean closed;

        private Reservation(
                BoundedHandlerExecutor.Reservation delegate
        ) {

            this.delegate =
                    Objects.requireNonNull(delegate);
        }

        private void begin() {

            if (used || closed) {

                throw new IllegalStateException(
                        "Execution reservation is unavailable"
                );
            }

            used = true;
        }

        private void finish() {

            if (!closed) {

                closed = true;

                delegate.close();
            }
        }

        @Override
        public void close() {

            synchronized (admissionLock) {

                // Only the engine may finish a reservation
                // after execution admission.
                if (!used) {

                    finish();
                }
            }
        }
    }

    public HandlerExecutionOutcome execute(
            WorkerExecutionGrant grant,
            Reservation reservation
    ) {

        Objects.requireNonNull(grant);
        Objects.requireNonNull(reservation);

        if (reservation.owner != this) {

            throw new IllegalArgumentException(
                    "Reservation belongs to another worker engine"
            );
        }

        ActiveEntry registered = null;

        boolean begun = false;

        try {

            JobExecutionContext context;

            synchronized (admissionLock) {

                if (!accepting) {

                    reject(
                            RejectionReason.ENGINE_SHUTDOWN
                    );
                }

                reservation.begin();

                begun = true;

                Instant now = clock.instant();

                validateGrant(grant, now);

                Duration remaining =
                        grant.remainingBudget(now);

                var control =
                        new ExecutionControl(remaining);

                var entry = new ActiveEntry(
                        grant,
                        control
                );

                ActiveEntry existing =
                        active.putIfAbsent(
                                grant.executionId(),
                                entry
                        );

                if (existing != null) {

                    reject(
                            RejectionReason.EXECUTION_ALREADY_ACTIVE
                    );
                }

                registered = entry;

                context = new JobExecutionContext(
                        grant.executionId(),
                        grant.jobId(),
                        grant.jobType(),
                        grant.priority(),
                        grant.payload(),
                        grant.attemptNumber(),
                        grant.startedAt(),
                        control
                );
            }

            return executor.runReserved(
                    context,
                    reservation.delegate
            );

        } finally {

            if (begun) {

                synchronized (admissionLock) {

                    reservation.finish();

                    if (registered != null) {

                        ActiveEntry completed = registered;

                        reservation.delegate.released()
                                .thenRun(() -> {

                                    synchronized (admissionLock) {

                                        active.remove(
                                                grant.executionId(),
                                                completed
                                        );

                                        admissionLock.notifyAll();
                                    }
                                });
                    }
                }
            }
        }
    }

    public boolean cancel(
            UUID executionId,
            long attemptId,
            long fencingToken
    ) {

        Objects.requireNonNull(executionId);

        if (attemptId <= 0 || fencingToken <= 0) {

            throw new IllegalArgumentException(
                    "Invalid cancellation identity"
            );
        }

        ActiveEntry entry =
                active.get(executionId);

        if (entry == null) {

            return false;
        }

        WorkerExecutionGrant grant =
                entry.grant();

        if (grant.attemptId() != attemptId
                || grant.fencingToken() != fencingToken) {

            return false;
        }

        entry.cancel();

        return true;
    }

    public List<ActiveExecution> activeExecutions() {

        return active.values()
                .stream()
                .map(ActiveEntry::snapshot)
                .sorted(
                        Comparator.comparing(
                                ActiveExecution::executionId
                        )
                )
                .toList();
    }

    public int activeExecutionCount() {

        return active.size();
    }

    private void validateGrant(
            WorkerExecutionGrant grant,
            Instant now
    ) {

        if (executor.isShutdown()) {

            reject(
                    RejectionReason.ENGINE_SHUTDOWN
            );
        }

        if (!grant.targets(workerId, instanceId)) {

            reject(
                    RejectionReason.WRONG_WORKER_INSTANCE
            );
        }

        if (now.isBefore(grant.startedAt())) {

            reject(
                    RejectionReason.GRANT_NOT_YET_VALID
            );
        }

        if (!now.isBefore(grant.leaseExpiresAt())) {

            reject(
                    RejectionReason.LEASE_EXPIRED
            );
        }

        if (!now.isBefore(grant.executionDeadline())) {

            reject(
                    RejectionReason.EXECUTION_DEADLINE_EXPIRED
            );
        }

        if (!registry.supportedTypes()
                .contains(grant.jobType())) {

            reject(
                    RejectionReason.UNSUPPORTED_JOB_TYPE
            );
        }
    }

    private static void reject(
            RejectionReason reason
    ) {

        throw new GrantRejectedException(reason);
    }

    public int maxConcurrentJobs() {

        return executor.maxConcurrentHandlers();
    }

    public int availableSlots() {

        return accepting
                ? executor.availableSlots()
                : 0;
    }

    public int occupiedSlots() {

        return executor.occupiedSlots();
    }

    public boolean isShutdown() {

        return !accepting;
    }

    void stopAdmission() {

        synchronized (admissionLock) {

            accepting = false;

            // Closing reservations invokes release
            // callbacks, so iterate over a snapshot.
            for (Reservation reservation :
                    List.copyOf(reservations)) {

                reservation.close();
            }

            admissionLock.notifyAll();
        }
    }

    private void cancelRemainingExecutions() {

        synchronized (admissionLock) {

            active.values().forEach(
                    ActiveEntry::cancel
            );
        }
    }

    private boolean awaitDrained(
            Duration timeout
    ) throws InterruptedException {

        long budget = timeout.toNanos();

        long started = System.nanoTime();

        synchronized (admissionLock) {

            while (!reservations.isEmpty()
                    || !active.isEmpty()) {

                long remaining =
                        budget
                        - (System.nanoTime() - started);

                if (remaining <= 0) {

                    return false;
                }

                TimeUnit.NANOSECONDS.timedWait(
                        admissionLock,
                        remaining
                );
            }

            return true;
        }
    }

    private static void validateShutdownTimeout(
            Duration timeout
    ) {

        Objects.requireNonNull(timeout);

        if (timeout.isNegative()
                || timeout.compareTo(
                        Duration.ofSeconds(60)
                ) > 0) {

            throw new IllegalArgumentException(
                    "Shutdown timeout must be between zero and 60 seconds"
            );
        }
    }

    public ShutdownResult shutdown(
            Duration gracefulTimeout,
            Duration cancellationTimeout
    ) {

        validateShutdownTimeout(gracefulTimeout);

        validateShutdownTimeout(cancellationTimeout);

        stopAdmission();

        try {

            if (Thread.currentThread().isInterrupted()) {

                throw new InterruptedException();
            }

            if (awaitDrained(gracefulTimeout)) {

                executor.close();

                return ShutdownResult.DRAINED;
            }

            cancelRemainingExecutions();

            executor.close();

            if (awaitDrained(cancellationTimeout)) {

                return ShutdownResult.CANCELLED_AND_DRAINED;
            }

            return ShutdownResult.INCOMPLETE;

        } catch (InterruptedException exception) {

            cancelRemainingExecutions();

            executor.close();

            Thread.currentThread().interrupt();

            return ShutdownResult.INTERRUPTED;
        }
    }

    @Override
    public void close() {

        stopAdmission();

        cancelRemainingExecutions();

        executor.close();
    }
}
