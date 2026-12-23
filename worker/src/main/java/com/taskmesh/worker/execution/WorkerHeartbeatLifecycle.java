package com.taskmesh.worker.execution;

import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;

import java.time.Duration;
import java.util.Objects;

@Order(4)
public final class WorkerHeartbeatLifecycle
        implements ApplicationRunner, DisposableBean {

    private static final System.Logger LOGGER =
            System.getLogger(
                    WorkerHeartbeatLifecycle.class.getName()
            );

    private final WorkerExecutionRuntime execution;

    private final WorkerHeartbeatRuntime heartbeat;

    private boolean started;

    private boolean stopping;

    public WorkerHeartbeatLifecycle(
            WorkerExecutionRuntime execution,
            WorkerHeartbeatRuntime heartbeat
    ) {

        this.execution = Objects.requireNonNull(execution);

        this.heartbeat = Objects.requireNonNull(heartbeat);
    }

    @Override
    public synchronized void run(
            ApplicationArguments arguments
    ) {

        if (stopping) {

            throw new IllegalStateException(
                    "Heartbeat lifecycle is stopping"
            );
        }

        if (started) {

            return;
        }

        if (!execution.isAccepting()) {

            throw new IllegalStateException(
                    "Execution runtime must be ready before heartbeat publication"
            );
        }

        heartbeat.start();

        started = true;

        LOGGER.log(
                System.Logger.Level.INFO,
                "Automatic worker heartbeat publication started"
        );
    }

    @Override
    public synchronized void destroy() {

        if (stopping) {

            return;
        }

        stopping = true;

        try {

            if (started) {

                // Close actual execution admission
                // before advertising closed admission.
                execution.stopAdmission();
            }

        } finally {

            boolean terminated = heartbeat.stop(
                    Duration.ofSeconds(5)
            );

            if (!terminated) {

                LOGGER.log(
                        System.Logger.Level.WARNING,
                        "Heartbeat scheduler termination could not be confirmed"
                );
            }
        }
    }
}
