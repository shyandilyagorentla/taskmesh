package com.taskmesh.worker.execution;

import com.taskmesh.worker.registration.WorkerLifecycleRuntime;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerHeartbeatLifecycleTest {

    private final WorkerExecutionRuntime execution =
            mock(WorkerExecutionRuntime.class);

    private final WorkerHeartbeatRuntime heartbeat =
            mock(WorkerHeartbeatRuntime.class);

    private final WorkerHeartbeatLifecycle lifecycle =
            new WorkerHeartbeatLifecycle(
                    execution,
                    heartbeat
            );

    @Test
    void shouldRejectStartupBeforeExecutionReadiness() {

        when(execution.isAccepting())
                .thenReturn(false);

        assertThrows(
                IllegalStateException.class,
                () -> lifecycle.run(null)
        );

        verifyNoInteractions(heartbeat);
    }

    @Test
    void shouldStartHeartbeatOnlyOnceAfterReadiness() {

        when(execution.isAccepting())
                .thenReturn(true);

        lifecycle.run(null);

        lifecycle.run(null);

        var ordered = inOrder(execution, heartbeat);

        ordered.verify(execution).isAccepting();

        ordered.verify(heartbeat).start();

        verify(heartbeat, times(1)).start();
    }

    @Test
    void shouldCloseExecutionAdmissionBeforeStoppingHeartbeat() {

        when(execution.isAccepting())
                .thenReturn(true);

        when(heartbeat.stop(Duration.ofSeconds(5)))
                .thenReturn(true);

        lifecycle.run(null);

        lifecycle.destroy();

        lifecycle.destroy();

        var ordered = inOrder(execution, heartbeat);

        ordered.verify(execution).isAccepting();

        ordered.verify(heartbeat).start();

        ordered.verify(execution).stopAdmission();

        ordered.verify(heartbeat)
                .stop(Duration.ofSeconds(5));

        verify(execution, times(1)).stopAdmission();

        verify(heartbeat, times(1))
                .stop(Duration.ofSeconds(5));

        verify(execution, never()).destroy();

        assertThrows(
                IllegalStateException.class,
                () -> lifecycle.run(null)
        );
    }

    @Test
    void shouldLeaveExecutionCleanupToSpringAfterIncompleteHeartbeatStop() {

        when(execution.isAccepting())
                .thenReturn(true);

        when(heartbeat.stop(Duration.ofSeconds(5)))
                .thenReturn(false);

        lifecycle.run(null);

        assertDoesNotThrow(lifecycle::destroy);

        verify(execution).stopAdmission();

        verify(execution, never()).destroy();

        verify(heartbeat).stop(
                Duration.ofSeconds(5)
        );
    }

    @Test
    void shouldNotCloseExecutionAdmissionWhenHeartbeatNeverStarted() {

        lifecycle.destroy();

        verifyNoInteractions(execution);

        verify(heartbeat).stop(
                Duration.ofSeconds(5)
        );

        verify(heartbeat, never()).start();

        assertThrows(
                IllegalStateException.class,
                () -> lifecycle.run(null)
        );
    }

    @Test
    void shouldCloseBothExecutionAndPendingResultAdmissionGates() {

        var engine =
                mock(WorkerExecutionEngine.class);

        var pending =
                mock(WorkerPendingResults.class);

        var coordinator =
                mock(WorkerExecutionCoordinator.class);

        var retry =
                mock(WorkerResultRetryRuntime.class);

        var registration =
                mock(WorkerLifecycleRuntime.class);

        when(registration.isOnline())
                .thenReturn(true);

        var runtime = new WorkerExecutionRuntime(
                engine,
                pending,
                coordinator,
                retry,
                registration
        );

        runtime.run(null);

        assertTrue(runtime.isAccepting());

        runtime.stopAdmission();

        assertFalse(runtime.isAccepting());

        verify(pending).stopAdmission();

        verify(engine).stopAdmission();

        // Closing admission must not prematurely
        // stop the result retry scheduler.
        verify(retry, never()).stop(
                any(Duration.class)
        );
    }
}
