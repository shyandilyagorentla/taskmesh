package com.taskmesh.worker.registration;

import com.taskmesh.worker.config.WorkerProperties;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class WorkerRegistrationConfigurationTest {

    private final ApplicationContextRunner contextRunner =
            new ApplicationContextRunner()
                    .withUserConfiguration(
                            WorkerRegistrationConfiguration.class
                    )
                    .withBean(
                            WorkerProperties.class,
                            () -> new WorkerProperties(
                                    "worker-test",
                                    "Test Worker",
                                    2,
                                    10
                            )
                    );

    @Test
    void shouldDisableRegistrationByDefault() {

        contextRunner.run(context -> {

            assertThat(context)
                    .doesNotHaveBean(
                            WorkerRegistrationClient.class
                    )
                    .doesNotHaveBean(
                            WorkerStartupRegistration.class
                    );
        });
    }

    @Test
    void shouldCreateRegistrationBeansWhenEnabled() {

        contextRunner
                .withPropertyValues(
                        "taskmesh.worker.registration.enabled=true",
                        "taskmesh.worker.registration.backend-url=http://127.0.0.1:8093",
                        "taskmesh.worker.registration.secret="
                                + "a".repeat(64)
                )
                .run(context -> {

                    assertThat(context)
                            .hasSingleBean(
                                    WorkerRegistrationClient.class
                            )
                            .hasSingleBean(
                                    WorkerStartupRegistration.class
                            );

                    var registration = context.getBean(
                            WorkerStartupRegistration.class
                    );

                    assertThat(registration.isRegistered())
                            .isFalse();

                    assertThat(registration.instanceId())
                            .isNotNull();
                });
    }

    @Test
    void shouldRejectEnabledRegistrationWithoutCredentials() {

        contextRunner
                .withPropertyValues(
                        "taskmesh.worker.registration.enabled=true",
                        "taskmesh.worker.registration.secret="
                )
                .run(context -> {

                    assertThat(context).hasFailed();

                    assertThat(context.getStartupFailure())
                            .hasRootCauseInstanceOf(
                                    IllegalArgumentException.class
                            );
                });
    }
}
