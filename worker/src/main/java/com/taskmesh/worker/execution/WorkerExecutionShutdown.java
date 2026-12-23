package com.taskmesh.worker.execution;

import com.taskmesh.worker.registration.WorkerLifecycleRuntime;

import java.time.Duration;
import java.util.Objects;

public final class WorkerExecutionShutdown {

    private WorkerExecutionShutdown() {
    }

    public static WorkerExecutionEngine.ShutdownResult stop(
            WorkerExecutionEngine engine,
            WorkerLifecycleRuntime lifecycle
    ) {

        return stop(
                engine,
                lifecycle,
                Duration.ofSeconds(30),
                Duration.ofSeconds(5)
        );
    }

    public static WorkerExecutionEngine.ShutdownResult stop(
            WorkerExecutionEngine engine,
            WorkerLifecycleRuntime lifecycle,
            Duration gracefulTimeout,
            Duration cancellationTimeout
    ) {

        Objects.requireNonNull(engine);
        Objects.requireNonNull(lifecycle);

        boolean clean = false;

        try {

            var result = engine.shutdown(
                    gracefulTimeout,
                    cancellationTimeout
            );

            clean = result.clean();

            return result;

        } finally {

            if (!clean) {

                lifecycle.suppressOfflineNotification();
            }
        }
    }
}
