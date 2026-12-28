package com.taskmesh.worker.execution;

import com.taskmesh.common.execution.WorkerExecutionGrant;
import com.taskmesh.worker.registration.WorkerLifecycleRuntime;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import static com.taskmesh.worker.execution
        .WorkerExecutionEngine.ShutdownResult.*;

class WorkerExecutionRuntimeTest {

    private WorkerExecutionEngine engine;

    private WorkerPendingResults pending;

    private WorkerExecutionCoordinator coordinator;

    private WorkerResultRetryRuntime retryRuntime;

    private WorkerLifecycleRuntime lifecycle;

    @BeforeEach
    void setup() {

        engine = mock(WorkerExecutionEngine.class);

        pending = mock(WorkerPendingResults.class);

        coordinator = mock(
                WorkerExecutionCoordinator.class
        );

        retryRuntime = mock(
                WorkerResultRetryRuntime.class
        );

        lifecycle = mock(
                WorkerLifecycleRuntime.class
        );

        when(lifecycle.isOnline())
                .thenReturn(true);

        when(engine.shutdown(
                any(Duration.class),
                any(Duration.class)
        )).thenReturn(DRAINED);

        when(pending.isDrained())
                .thenReturn(true);

        when(retryRuntime.stop(
                any(Duration.class)
        )).thenReturn(true);
    }

    private WorkerExecutionRuntime runtime() {

        return runtime(Duration.ZERO);
    }

    private WorkerExecutionRuntime runtime(
            Duration resultDrainTimeout
    ) {

        return new WorkerExecutionRuntime(
                engine,
                pending,
                coordinator,
                retryRuntime,
                lifecycle,
                Duration.ZERO,
                Duration.ZERO,
                resultDrainTimeout,
                Duration.ZERO
        );
    }


    @Test
    void shouldNotRetireBeforeGracefulDrain() {

        var runtime = runtime();

        assertFalse(runtime.tryCompleteDrain());

        runtime.run(null);

        assertFalse(runtime.tryCompleteDrain());

        assertFalse(runtime.isDrainCompleted());

        assertTrue(runtime.isAccepting());

        verify(lifecycle, never())
                .tryReportDrainedOffline();

        runtime.destroy();
    }

    @Test
    void shouldWaitForHandlersAndResultsAndRetryRetirement() {

        var runtime = runtime();

        runtime.run(null);

        runtime.beginDrain();

        when(engine.occupiedSlots())
                .thenReturn(1);

        assertFalse(runtime.tryCompleteDrain());

        verify(lifecycle, never())
                .tryReportDrainedOffline();

        when(engine.occupiedSlots())
                .thenReturn(0);

        when(pending.isDrained())
                .thenReturn(false);

        assertFalse(runtime.tryCompleteDrain());

        verify(lifecycle, never())
                .tryReportDrainedOffline();

        when(pending.isDrained())
                .thenReturn(true);

        when(lifecycle.tryReportDrainedOffline())
                .thenReturn(false, true);

        assertFalse(runtime.tryCompleteDrain());

        assertFalse(runtime.isDrainCompleted());

        assertFalse(runtime.isAccepting());

        assertTrue(runtime.tryCompleteDrain());

        assertTrue(runtime.isDrainCompleted());

        assertTrue(runtime.tryCompleteDrain());

        verify(lifecycle, times(2))
                .tryReportDrainedOffline();

        verify(engine, never()).stopAdmission();

        verify(retryRuntime, never())
                .stop(any(Duration.class));

        runtime.destroy();
    }

    @Test
    void shouldGateExecutionAndStartReportingOnlyOnce() {

        var runtime = runtime();

        var grant = mock(WorkerExecutionGrant.class);

        assertFalse(runtime.isAccepting());

        assertTrue(
                runtime.execute(grant).isEmpty()
        );

        verifyNoInteractions(coordinator);

        runtime.run(null);

        runtime.run(null);

        assertTrue(runtime.isAccepting());

        verify(retryRuntime, times(1)).start();

        when(coordinator.execute(grant))
                .thenReturn(Optional.empty());

        assertTrue(
                runtime.execute(grant).isEmpty()
        );

        verify(coordinator, times(1))
                .execute(grant);

        runtime.destroy();

        assertFalse(runtime.isAccepting());

        assertTrue(
                runtime.execute(grant).isEmpty()
        );

        verify(coordinator, times(1))
                .execute(grant);

        assertThrows(
                IllegalStateException.class,
                () -> runtime.run(null)
        );
    }

    @Test
    void shouldRejectStartupBeforeWorkerIsOnline() {

        when(lifecycle.isOnline())
                .thenReturn(false);

        var runtime = runtime();

        assertThrows(
                IllegalStateException.class,
                () -> runtime.run(null)
        );

        assertFalse(runtime.isAccepting());

        verify(retryRuntime, never()).start();

        runtime.destroy();
    }

    @Test
    void shouldDrainInCorrectOrderAndAllowOfflineNotification() {

        var runtime = runtime();

        runtime.run(null);

        runtime.destroy();

        runtime.destroy();

        var ordered = inOrder(
                retryRuntime,
                pending,
                engine
        );

        ordered.verify(retryRuntime).start();

        ordered.verify(pending).stopAdmission();

        ordered.verify(engine).shutdown(
                Duration.ZERO,
                Duration.ZERO
        );

        ordered.verify(pending).isDrained();

        ordered.verify(retryRuntime).stop(
                Duration.ZERO
        );

        ordered.verify(pending).isDrained();

        verify(engine, times(1)).shutdown(
                Duration.ZERO,
                Duration.ZERO
        );

        verify(retryRuntime, times(1)).stop(
                Duration.ZERO
        );

        verify(lifecycle, never())
                .suppressOfflineNotification();
    }

    @Test
    void shouldSuppressOfflineWhenResultsRemainUnacknowledged() {

        when(pending.isDrained())
                .thenReturn(false);

        var runtime = runtime();

        runtime.run(null);

        runtime.destroy();

        assertFalse(runtime.isAccepting());

        verify(retryRuntime).stop(
                Duration.ZERO
        );

        verify(lifecycle)
                .suppressOfflineNotification();
    }

    @Test
    void shouldSuppressOfflineWhenHandlersFailToTerminate() {

        when(engine.shutdown(
                any(Duration.class),
                any(Duration.class)
        )).thenReturn(INCOMPLETE);

        var runtime = runtime();

        runtime.run(null);

        runtime.destroy();

        verify(retryRuntime).stop(
                Duration.ZERO
        );

        verify(lifecycle)
                .suppressOfflineNotification();
    }

    @Test
    void shouldSuppressOfflineWhenRetrySchedulerCannotStop() {

        when(retryRuntime.stop(
                any(Duration.class)
        )).thenReturn(false);

        var runtime = runtime();

        runtime.run(null);

        runtime.destroy();

        verify(lifecycle)
                .suppressOfflineNotification();
    }

    @Test
    void shouldPreserveInterruptedShutdown() {

        when(pending.isDrained())
                .thenReturn(false);

        var runtime = runtime();

        runtime.run(null);

        try {

            Thread.currentThread().interrupt();

            runtime.destroy();

            assertTrue(
                    Thread.currentThread().isInterrupted()
            );

            verify(retryRuntime).stop(
                    Duration.ZERO
            );

            verify(lifecycle)
                    .suppressOfflineNotification();

        } finally {

            Thread.interrupted();
        }
    }

    @Test
    void shouldStopSchedulerEvenWhenExecutionShutdownThrows() {

        when(engine.shutdown(
                any(Duration.class),
                any(Duration.class)
        )).thenThrow(
                new IllegalStateException(
                        "Controlled shutdown failure"
                )
        );

        var runtime = runtime();

        runtime.run(null);

        runtime.destroy();

        verify(engine).close();

        verify(retryRuntime).stop(
                Duration.ZERO
        );

        verify(lifecycle)
                .suppressOfflineNotification();
    }

    @Test
    void shouldAllowPendingResultsToDrainBeforeStoppingScheduler() {

        when(pending.isDrained())
                .thenReturn(
                        false,
                        true,
                        true
                );

        var runtime = runtime(
                Duration.ofSeconds(2)
        );

        runtime.run(null);

        runtime.destroy();

        var ordered = inOrder(
                pending,
                retryRuntime
        );

        ordered.verify(retryRuntime).start();

        ordered.verify(pending).stopAdmission();

        ordered.verify(pending, times(2))
                .isDrained();

        ordered.verify(retryRuntime).stop(
                Duration.ZERO
        );

        ordered.verify(pending).isDrained();

        verify(lifecycle, never())
                .suppressOfflineNotification();
    }

    private WorkerExecutionRuntime runtimeWithLogs(
            WorkerExecutionLogRuntime logs
    ) {

        return new WorkerExecutionRuntime(
                engine,
                pending,
                coordinator,
                retryRuntime,
                lifecycle,
                Duration.ZERO,
                Duration.ZERO,
                Duration.ZERO,
                Duration.ZERO,
                logs
        );
    }

    @Test
    void shouldWaitForCollectorsAndDiagnosticDeliveryBeforeRetirement() {

        var logs = mock(WorkerExecutionLogRuntime.class);

        when(logs.snapshot()).thenReturn(
                new WorkerExecutionLogBuffer.Snapshot(
                        32, 0, 0
                )
        );

        when(logs.stop(any(Duration.class)))
                .thenReturn(true);

        var runtime = runtimeWithLogs(logs);

        try {

            runtime.run(null);
            runtime.run(null);

            verify(logs, times(1)).start();

            runtime.beginDrain();

            when(coordinator.hasPendingDiagnosticCollectors())
                    .thenReturn(true);

            when(logs.isDrained()).thenReturn(true);

            assertFalse(runtime.tryCompleteDrain());

            verify(lifecycle, never())
                    .tryReportDrainedOffline();

            when(coordinator.hasPendingDiagnosticCollectors())
                    .thenReturn(false);

            when(logs.isDrained()).thenReturn(false);

            assertFalse(runtime.tryCompleteDrain());

            verify(lifecycle, never())
                    .tryReportDrainedOffline();

            when(logs.isDrained()).thenReturn(true);

            when(lifecycle.tryReportDrainedOffline())
                    .thenReturn(true);

            assertTrue(runtime.tryCompleteDrain());

            assertTrue(runtime.isDrainCompleted());

            verify(lifecycle, times(1))
                    .tryReportDrainedOffline();

        } finally {

            runtime.destroy();
        }

        verify(logs, times(1)).stop(Duration.ZERO);
    }

    @Test
    void shouldStopDiagnosticsWithoutInvalidatingCleanResultShutdown() {

        var logs = mock(WorkerExecutionLogRuntime.class);

        when(logs.isDrained()).thenReturn(true);

        when(logs.snapshot()).thenReturn(
                new WorkerExecutionLogBuffer.Snapshot(
                        32, 0, 1
                )
        );

        when(logs.stop(any(Duration.class)))
                .thenReturn(false);

        var runtime = runtimeWithLogs(logs);

        runtime.run(null);
        runtime.destroy();
        runtime.destroy();

        verify(logs, times(1)).start();

        verify(logs, times(1)).stop(Duration.ZERO);

        verify(lifecycle, never())
                .suppressOfflineNotification();
    }
}
