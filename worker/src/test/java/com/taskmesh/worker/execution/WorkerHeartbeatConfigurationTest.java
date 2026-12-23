package com.taskmesh.worker.execution;

import com.taskmesh.worker.config.WorkerProperties;
import com.taskmesh.worker.registration.WorkerStartupRegistration;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.annotation.Order;

import java.util.Arrays;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerHeartbeatConfigurationTest {

    private static final UUID INSTANCE_ID =
            UUID.randomUUID();

    private final WorkerStartupRegistration startup =
            mock(WorkerStartupRegistration.class);

    private final WorkerExecutionRuntime execution =
            mock(WorkerExecutionRuntime.class);

    private final WorkerProperties properties =
            new WorkerProperties(
                    "worker-1",
                    "Test Worker",
                    4,
                    10
            );

    private ApplicationContextRunner baseRunner() {

        when(startup.instanceId())
                .thenReturn(INSTANCE_ID);

        return new ApplicationContextRunner()
                .withUserConfiguration(
                        WorkerHeartbeatConfiguration.class
                )
                .withBean(
                        WorkerProperties.class,
                        () -> properties
                )
                .withBean(
                        WorkerStartupRegistration.class,
                        () -> startup
                )
                .withPropertyValues(
                        "taskmesh.worker.registration.enabled=true",
                        "taskmesh.worker.results.enabled=true",
                        "taskmesh.worker.registration.backend-url=http://127.0.0.1:8093",
                        "taskmesh.worker.registration.secret="
                                + "a".repeat(64)
                );
    }

    private ApplicationContextRunner runner() {

        return baseRunner().withBean(
                "workerExecutionRuntime",
                WorkerExecutionRuntime.class,
                () -> execution
        );
    }

    private ApplicationContextRunner enabled() {

        return runner().withPropertyValues(
                "taskmesh.worker.presence.enabled=true"
        );
    }

    @Test
    void shouldDisableHeartbeatBeansByDefault() {

        baseRunner().run(context -> {

            assertNull(context.getStartupFailure());

            assertTrue(
                    context.getBeansOfType(
                            WorkerHeartbeatHttpClient.class
                    ).isEmpty()
            );

            assertTrue(
                    context.getBeansOfType(
                            WorkerHeartbeatLifecycle.class
                    ).isEmpty()
            );
        });

        runner().withPropertyValues(
                "taskmesh.worker.presence.enabled=false"
        ).run(context -> {

            assertNull(context.getStartupFailure());

            assertTrue(
                    context.getBeansOfType(
                            WorkerHeartbeatRuntime.class
                    ).isEmpty()
            );
        });
    }

    @Test
    void shouldCreateAllHeartbeatBeansAndDestructionDependencies() {

        enabled().run(context -> {

            assertNull(context.getStartupFailure());

            assertNotNull(
                    context.getBean(
                            WorkerHeartbeatHttpClient.class
                    )
            );

            var factory = context.getBean(
                    WorkerHeartbeatSnapshotFactory.class
            );

            assertEquals(0L, factory.lastSequence());

            var heartbeat = context.getBean(
                    WorkerHeartbeatRuntime.class
            );

            assertFalse(heartbeat.isRunning());

            assertNotNull(
                    context.getBean(
                            WorkerHeartbeatLifecycle.class
                    )
            );

            assertEquals(
                    4,
                    WorkerHeartbeatLifecycle.class
                            .getAnnotation(Order.class)
                            .value()
            );

            var beans = context.getBeanFactory();

            assertTrue(
                    Arrays.asList(
                            beans.getDependentBeans(
                                    "workerExecutionRuntime"
                            )
                    ).contains(
                            "workerHeartbeatLifecycle"
                    )
            );

            assertTrue(
                    Arrays.asList(
                            beans.getDependentBeans(
                                    "workerHeartbeatRuntime"
                            )
                    ).contains(
                            "workerHeartbeatLifecycle"
                    )
            );

            assertTrue(
                    Arrays.asList(
                            beans.getDependentBeans(
                                    "workerHeartbeatHttpClient"
                            )
                    ).contains(
                            "workerHeartbeatRuntime"
                    )
            );
        });

        // ContextRunner does not invoke ApplicationRunner.
        // Closing an unstarted heartbeat must not close
        // the execution admission gate.
        verify(execution, never()).stopAdmission();
    }

    @Test
    void shouldRequireRegistrationAndResultReporting() {

        enabled().withPropertyValues(
                "taskmesh.worker.registration.enabled=false"
        ).run(context -> {

            assertNotNull(context.getStartupFailure());
        });

        enabled().withPropertyValues(
                "taskmesh.worker.results.enabled=false"
        ).run(context -> {

            assertNotNull(context.getStartupFailure());
        });
    }

    @Test
    void shouldRejectMissingRuntimeOrInvalidCredentials() {

        baseRunner().withPropertyValues(
                "taskmesh.worker.presence.enabled=true"
        ).run(context -> {

            assertNotNull(context.getStartupFailure());
        });

        enabled().withPropertyValues(
                "taskmesh.worker.registration.secret=invalid"
        ).run(context -> {

            assertNotNull(context.getStartupFailure());
        });

        enabled().withPropertyValues(
                "taskmesh.worker.registration.backend-url=http://example.com"
        ).run(context -> {

            assertNotNull(context.getStartupFailure());
        });
    }
}
