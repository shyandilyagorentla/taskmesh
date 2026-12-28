package com.taskmesh.worker.execution;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerResultRetryLifecycleTest {

    @Test
    void shouldRejectInvalidRetryRuntimeIntervals() {
        var processor = mock(WorkerResultRetryProcessor.class);

        for (Duration interval : new Duration[]{
                Duration.ZERO,
                Duration.ofMillis(9),
                Duration.ofSeconds(61)
        }) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new WorkerResultRetryRuntime(
                            processor, interval
                    )
            );
        }

        verifyNoInteractions(processor);
    }

    @Test
    void shouldPreventRestartAfterRuntimeClosure() {
        var processor = mock(WorkerResultRetryProcessor.class);

        try (var runtime = new WorkerResultRetryRuntime(
                processor,
                Duration.ofMillis(100)
        )) {
            assertFalse(runtime.isRunning());

            assertTrue(
                    runtime.stop(Duration.ofSeconds(1))
            );

            assertFalse(runtime.isRunning());

            assertThrows(
                    IllegalStateException.class,
                    runtime::start
            );

            verifyNoInteractions(processor);
        }
    }
}
