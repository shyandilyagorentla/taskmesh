package com.taskmesh.worker.execution;

import com.taskmesh.worker.config.WorkerProperties;
import com.taskmesh.worker.registration.WorkerStartupRegistration;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.util.UUID;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

import static org.mockito.Mockito.*;

class WorkerResultReportingConfigurationTest {

    private static final String WORKER =
            "worker-test";

    private static final String SECRET =
            "a".repeat(64);

    private final UUID instanceId =
            UUID.randomUUID();

    private WorkerProperties properties() {

        var properties =
                mock(WorkerProperties.class);

        when(properties.id())
                .thenReturn(WORKER);

        return properties;
    }

    private WorkerStartupRegistration startup() {

        var startup =
                mock(WorkerStartupRegistration.class);

        when(startup.instanceId())
                .thenReturn(instanceId);

        return startup;
    }

    private ApplicationContextRunner runner() {

        return new ApplicationContextRunner()
                .withUserConfiguration(
                        WorkerResultReportingConfiguration.class
                )
                .withBean(
                        WorkerProperties.class,
                        this::properties
                )
                .withBean(
                        WorkerStartupRegistration.class,
                        this::startup
                );
    }

    private ApplicationContextRunner enabledRunner() {

        return runner()
                .withPropertyValues(
                        "taskmesh.worker.results.enabled=true",
                        "taskmesh.worker.registration.enabled=true",
                        "taskmesh.worker.registration.backend-url=http://localhost:8093",
                        "taskmesh.worker.registration.secret="
                                + SECRET
                );
    }

    @Test
    void shouldDisableResultReportingByDefault() {

        runner().run(context -> {

            assertNull(
                    context.getStartupFailure()
            );

            assertTrue(
                    context.getBeansOfType(
                            WorkerResultReportingClient.class
                    ).isEmpty()
            );
        });
    }

    @Test
    void shouldCreateReportingClientWhenEnabled() {

        enabledRunner().run(context -> {

            assertNull(
                    context.getStartupFailure()
            );

            assertEquals(
                    1,
                    context.getBeansOfType(
                            WorkerResultReportingClient.class
                    ).size()
            );

            assertNotNull(
                    context.getBean(
                            WorkerResultReportingClient.class
                    )
            );

            verify(
                    context.getBean(
                            WorkerStartupRegistration.class
                    )
            ).instanceId();
        });
    }

    @Test
    void shouldRejectReportingWithoutRegistration() {

        runner()
                .withPropertyValues(
                        "taskmesh.worker.results.enabled=true",
                        "taskmesh.worker.registration.enabled=false",
                        "taskmesh.worker.registration.secret="
                                + SECRET
                )
                .run(context -> {

                    assertNotNull(
                            context.getStartupFailure()
                    );

                    assertTrue(
                            containsMessage(
                                    context.getStartupFailure(),
                                    "Result reporting requires worker registration"
                            )
                    );
                });
    }

    @Test
    void shouldRejectInvalidReportingCredentials() {

        runner()
                .withPropertyValues(
                        "taskmesh.worker.results.enabled=true",
                        "taskmesh.worker.registration.enabled=true",
                        "taskmesh.worker.registration.secret=invalid"
                )
                .run(context -> {

                    assertNotNull(
                            context.getStartupFailure()
                    );

                    assertTrue(
                            containsMessage(
                                    context.getStartupFailure(),
                                    "Invalid reporting credentials"
                            )
                    );
                });
    }

    @Test
    void shouldRejectUnencryptedRemoteBackend() {

        runner()
                .withPropertyValues(
                        "taskmesh.worker.results.enabled=true",
                        "taskmesh.worker.registration.enabled=true",
                        "taskmesh.worker.registration.backend-url=http://example.com",
                        "taskmesh.worker.registration.secret="
                                + SECRET
                )
                .run(context -> {

                    assertNotNull(
                            context.getStartupFailure()
                    );

                    assertTrue(
                            containsMessage(
                                    context.getStartupFailure(),
                                    "Remote result reporting requires HTTPS"
                            )
                    );
                });
    }

    @Test
    void shouldCloseReportingClientWhenSpringContextStops() {

        var reference =
                new AtomicReference<
                        WorkerResultReportingClient>();

        enabledRunner().run(context -> {

            assertNull(
                    context.getStartupFailure()
            );

            reference.set(
                    context.getBean(
                            WorkerResultReportingClient.class
                    )
            );
        });

        var client = reference.get();

        assertNotNull(client);

        var error = assertThrows(
                WorkerResultReportingClient
                        .ReportingException.class,

                () -> client.report(null)
        );

        assertEquals(
                WorkerResultReportingClient
                        .FailureReason.CLOSED,

                error.reason()
        );
    }

    private static boolean containsMessage(
            Throwable error,
            String expected
    ) {

        for (
                Throwable current = error;
                current != null;
                current = current.getCause()
        ) {

            if (current.getMessage() != null
                    && current.getMessage().contains(
                            expected
                    )) {

                return true;
            }

            if (current.getCause() == current) {

                break;
            }
        }

        return false;
    }
}
