package com.taskmesh.worker.execution;

import com.taskmesh.worker.config.WorkerProperties;
import com.taskmesh.worker.registration.WorkerStartupRegistration;
import com.taskmesh.worker.registration.WorkerLifecycleRuntime;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerExecutionRuntimeConfigurationTest {

    private ApplicationContextRunner runner() {

        var properties = mock(
                WorkerProperties.class
        );

        when(properties.id())
                .thenReturn("worker-test");

        when(properties.maxConcurrentJobs())
                .thenReturn(2);

        var startup = mock(
                WorkerStartupRegistration.class
        );

        when(startup.instanceId())
                .thenReturn(UUID.randomUUID());

        var lifecycle = mock(
                WorkerLifecycleRuntime.class
        );

        var client = mock(
                WorkerResultReportingClient.class
        );

        return new ApplicationContextRunner()
                .withUserConfiguration(
                        WorkerExecutionRuntimeConfiguration.class
                )
                .withBean(
                        WorkerProperties.class,
                        () -> properties
                )
                .withBean(
                        WorkerStartupRegistration.class,
                        () -> startup
                )
                .withBean(
                        WorkerLifecycleRuntime.class,
                        () -> lifecycle
                )
                .withBean(
                        WorkerResultReportingClient.class,
                        () -> client
                );
    }

    @Test
    void shouldDisableRuntimeByDefault() {

        runner().run(context -> {

            assertNull(
                    context.getStartupFailure()
            );

            assertTrue(
                    context.getBeansOfType(
                            WorkerExecutionRuntime.class
                    ).isEmpty()
            );
        });
    }

    @Test
    void shouldCreateRuntimeWithConfiguredPendingCapacity() {

        runner()
                .withPropertyValues(
                        "taskmesh.worker.results.enabled=true",
                        "taskmesh.worker.results.pending-capacity=8",
                        "taskmesh.worker.results.retry-batch=2",
                        "taskmesh.worker.results.retry-interval-ms=100"
                )
                .run(context -> {

                    assertNull(
                            context.getStartupFailure()
                    );

                    var runtime = context.getBean(
                            WorkerExecutionRuntime.class
                    );

                    assertNotNull(runtime);

                    assertEquals(
                            8,
                            runtime.snapshot().capacity()
                    );

                    assertEquals(
                            0,
                            runtime.snapshot().occupied()
                    );

                    assertFalse(
                            runtime.isAccepting()
                    );
                });
    }

    @Test
    void shouldRejectInvalidPendingCapacity() {

        runner()
                .withPropertyValues(
                        "taskmesh.worker.results.enabled=true",
                        "taskmesh.worker.results.pending-capacity=0"
                )
                .run(context -> {

                    assertNotNull(
                            context.getStartupFailure()
                    );
                });
    }
}
