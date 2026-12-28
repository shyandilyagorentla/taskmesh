package com.taskmesh.backend.execution;

import static com.taskmesh.backend.observability.RuntimeMetrics.Operation.*;
import static com.taskmesh.backend.observability.RuntimeMetrics.Outcome.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.scheduling.annotation.Scheduled;

import org.springframework.transaction.support
        .TransactionSynchronizationManager;

import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Non-transactional runtime scheduling of independent
 * distributed execution lifecycle coordinators.
 */
public final class DistributedRuntimeScheduler {

    private static final Logger log =
            LoggerFactory.getLogger(
                    DistributedRuntimeScheduler.class
            );

    public enum Stage {

        ASSIGNMENT_RECOVERY,

        RESULT_APPLICATION,

        LEASE_RECOVERY,

        RETRY_RECONCILIATION,

        ASSIGNMENT_DISPATCH
    }

    public record StageResult(

            int mutations,

            boolean degraded,

            Optional<String> failure

    ) {

        public StageResult {

            Objects.requireNonNull(failure);

            if (mutations < 0) {

                throw new IllegalArgumentException(
                        "Invalid runtime mutation count"
                );
            }

            if (failure.isPresent() && !degraded) {

                throw new IllegalArgumentException(
                        "Failed runtime stage must be degraded"
                );
            }
        }

        public static StageResult completed(

                int mutations,

                boolean degraded

        ) {

            return new StageResult(

                    mutations,

                    degraded,

                    Optional.empty()
            );
        }

        public static StageResult failed(
                RuntimeException exception
        ) {

            return new StageResult(

                    0,

                    true,

                    Optional.of(
                            exception.getClass().getSimpleName()
                    )
            );
        }
    }

    public record CycleResult(

            boolean skippedOverlap,

            Map<Stage, StageResult> stages,

            long elapsedMs

    ) {

        public CycleResult {

            stages = Map.copyOf(stages);

            if (elapsedMs < 0) {

                throw new IllegalArgumentException(
                        "Invalid runtime cycle duration"
                );
            }

            if (skippedOverlap && !stages.isEmpty()) {

                throw new IllegalArgumentException(
                        "Skipped cycle cannot contain stage results"
                );
            }

            if (!skippedOverlap
                    && stages.size() != Stage.values().length) {

                throw new IllegalArgumentException(
                        "Incomplete runtime cycle summary"
                );
            }
        }

        public int mutations() {

            return stages.values()
                    .stream()
                    .mapToInt(StageResult::mutations)
                    .sum();
        }

        public long failedStages() {

            return stages.values()
                    .stream()
                    .filter(stage -> stage.failure().isPresent())
                    .count();
        }

        public long degradedStages() {

            return stages.values()
                    .stream()
                    .filter(StageResult::degraded)
                    .count();
        }

        public boolean degraded() {

            return degradedStages() > 0;
        }
    }

    private final AtomicBoolean running =
            new AtomicBoolean(false);

    private final DistributedAssignmentRecoveryCoordinator
            assignments;

    private final DistributedWorkerResultCoordinator
            results;

    private final DistributedExecutionLeaseRecoveryCoordinator
            leases;

    private final DistributedRetryReconciliationCoordinator
            retries;

    private final DistributedAssignmentDispatchCoordinator
            dispatch;

    private com.taskmesh.backend.observability.RuntimeMetrics runtimeMetrics =
            com.taskmesh.backend.observability.RuntimeMetrics.disabled();

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    void configureRuntimeMetrics(com.taskmesh.backend.observability.RuntimeMetrics metrics) {
        this.runtimeMetrics = metrics;
    }

    public DistributedRuntimeScheduler(

            DistributedAssignmentRecoveryCoordinator assignments,

            DistributedWorkerResultCoordinator results,

            DistributedExecutionLeaseRecoveryCoordinator leases,

            DistributedRetryReconciliationCoordinator retries,

            DistributedAssignmentDispatchCoordinator dispatch

    ) {

        this.assignments = Objects.requireNonNull(assignments);

        this.results = Objects.requireNonNull(results);

        this.leases = Objects.requireNonNull(leases);

        this.retries = Objects.requireNonNull(retries);

        this.dispatch = Objects.requireNonNull(dispatch);
    }

    @Scheduled(

            fixedDelayString =
                    "${taskmesh.execution.distributed.runtime.fixed-delay-ms:1000}",

            initialDelayString =
                    "${taskmesh.execution.distributed.runtime.initial-delay-ms:3000}"
    )
    public void tick() {

        var result = runOnce();

        if (result.skippedOverlap()) {

            log.debug(
                    "Distributed runtime cycle skipped: previous cycle still running"
            );

            return;
        }

        if (result.degraded()) {

            log.warn(

                    "Distributed runtime degraded: "
                            + "mutations={}, failedStages={}, "
                            + "degradedStages={}, elapsedMs={}, stages={}",

                    result.mutations(),

                    result.failedStages(),

                    result.degradedStages(),

                    result.elapsedMs(),

                    result.stages()
            );

        } else if (result.mutations() > 0) {

            log.info(

                    "Distributed runtime cycle completed: "
                            + "mutations={}, elapsedMs={}, stages={}",

                    result.mutations(),

                    result.elapsedMs(),

                    result.stages()
            );

        } else {

            log.debug(

                    "Distributed runtime cycle idle: elapsedMs={}",

                    result.elapsedMs()
            );
        }
    }

    public CycleResult runOnce() {
        return runtimeMetrics.observe(DISTRIBUTED_CYCLE, this::runCycle,
                result -> result.skippedOverlap() ? SKIPPED : result.degraded() ? DEGRADED : SUCCESS);
    }

    private CycleResult runCycle() {

        if (TransactionSynchronizationManager
                .isActualTransactionActive()) {

            throw new IllegalStateException(

                    "Distributed runtime cycle must not "
                            + "run inside an enclosing transaction"
            );
        }

        if (!running.compareAndSet(false, true)) {

            return new CycleResult(

                    true,

                    Map.of(),

                    0L
            );
        }

        long started = System.nanoTime();

        try {

            Map<Stage, StageResult> stages =
                    new EnumMap<>(Stage.class);

            stages.put(

                    Stage.ASSIGNMENT_RECOVERY,

                    invoke(Stage.ASSIGNMENT_RECOVERY, () -> {

                        var result = assignments.runOnce();

                        return StageResult.completed(

                                result.mutations(),

                                result.degraded()
                        );
                    })
            );

            stages.put(

                    Stage.RESULT_APPLICATION,

                    invoke(Stage.RESULT_APPLICATION, () -> {

                        var result = results.runOnce();

                        return StageResult.completed(

                                result.applied(),

                                result.degraded()
                        );
                    })
            );

            stages.put(

                    Stage.LEASE_RECOVERY,

                    invoke(Stage.LEASE_RECOVERY, () -> {

                        var result = leases.runOnce();

                        return StageResult.completed(

                                result.recovered(),

                                result.degraded()
                        );
                    })
            );

            stages.put(

                    Stage.RETRY_RECONCILIATION,

                    invoke(Stage.RETRY_RECONCILIATION, () -> {

                        var result = retries.runOnce();

                        return StageResult.completed(

                                result.mutations(),

                                result.degraded()
                        );
                    })
            );

            stages.put(

                    Stage.ASSIGNMENT_DISPATCH,

                    invoke(Stage.ASSIGNMENT_DISPATCH, () -> {

                        var result = dispatch.runOnce();

                        return StageResult.completed(

                                result.dispatched(),

                                result.degraded()
                        );
                    })
            );

            return new CycleResult(

                    false,

                    stages,

                    TimeUnit.NANOSECONDS.toMillis(
                            System.nanoTime() - started
                    )
            );

        } finally {

            running.set(false);
        }
    }

    private StageResult invoke(

            Stage stage,

            Supplier<StageResult> operation

    ) {

        try {

            var metricOperation = com.taskmesh.backend.observability.RuntimeMetrics.Operation.valueOf(stage.name());
            var result = runtimeMetrics.observe(metricOperation,
                    () -> Objects.requireNonNull(operation.get()),
                    value -> value.failure().isPresent() ? FAILED : value.degraded() ? DEGRADED : SUCCESS);
            runtimeMetrics.mutations(metricOperation, result.mutations());
            return result;

        } catch (RuntimeException exception) {

            log.warn(

                    "Distributed runtime stage failed: "
                            + "stage={}, errorType={}",

                    stage,

                    exception.getClass().getSimpleName()
            );

            return StageResult.failed(exception);
        }
    }

    public boolean isRunning() {

        return running.get();
    }
}
