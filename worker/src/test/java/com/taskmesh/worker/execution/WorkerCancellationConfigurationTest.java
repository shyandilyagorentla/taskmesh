package com.taskmesh.worker.execution;

import com.taskmesh.worker.config.WorkerProperties;
import com.taskmesh.worker.registration.WorkerStartupRegistration;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerCancellationConfigurationTest {

    private final WorkerStartupRegistration startup =
            mock(WorkerStartupRegistration.class);

    private final WorkerExecutionRuntime execution =
            mock(WorkerExecutionRuntime.class);

    private ApplicationContextRunner runner() {

        when(startup.instanceId())
                .thenReturn(UUID.randomUUID());

        return new ApplicationContextRunner()
                .withUserConfiguration(
                        WorkerCancellationConfiguration.class
                )
                .withBean(
                        WorkerProperties.class,
                        () -> new WorkerProperties(
                                "worker-1",
                                "Test Worker",
                                4,
                                10
                        )
                )
                .withBean(
                        WorkerStartupRegistration.class,
                        () -> startup
                )
                .withBean(
                        WorkerExecutionRuntime.class,
                        () -> execution
                )
                .withPropertyValues(
                        "taskmesh.worker.registration.enabled=true",
                        "taskmesh.worker.registration.backend-url=http://127.0.0.1:8093",
                        "taskmesh.worker.registration.secret="
                                + "a".repeat(64)
                );
    }

    @Test
    void shouldEnableCancellationWithResultReporting() {

        runner()
                .withPropertyValues(
                        "taskmesh.worker.results.enabled=true"
                )
                .run(context -> {

                    assertNull(context.getStartupFailure());

                    assertEquals(
                            1,
                            context.getBeansOfType(
                                    WorkerCancellationRuntime.class
                            ).size()
                    );
                });
    }

    @Test
    void shouldDisableCancellationExplicitly() {

        runner()
                .withPropertyValues(
                        "taskmesh.worker.results.enabled=true",
                        "taskmesh.worker.cancellation.enabled=false"
                )
                .run(context -> {

                    assertNull(context.getStartupFailure());

                    assertTrue(
                            context.getBeansOfType(
                                    WorkerCancellationRuntime.class
                            ).isEmpty()
                    );
                });
    }

    @Test
    void shouldDisableCancellationWithoutResultReporting() {

        runner()
                .withPropertyValues(
                        "taskmesh.worker.results.enabled=false"
                )
                .run(context -> {

                    assertNull(context.getStartupFailure());

                    assertTrue(
                            context.getBeansOfType(
                                    WorkerCancellationRuntime.class
                            ).isEmpty()
                    );
                });
    }

    @Test
    void shouldRequireWorkerRegistration() {

        runner()
                .withPropertyValues(
                        "taskmesh.worker.results.enabled=true",
                        "taskmesh.worker.registration.enabled=false"
                )
                .run(context -> {

                    assertNotNull(
                            context.getStartupFailure()
                    );
                });
    }
}
