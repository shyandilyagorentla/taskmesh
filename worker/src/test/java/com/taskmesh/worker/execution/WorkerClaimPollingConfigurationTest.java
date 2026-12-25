package com.taskmesh.worker.execution;

import com.taskmesh.worker.config.WorkerProperties;

import com.taskmesh.worker.registration
        .WorkerStartupRegistration;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.runner
        .ApplicationContextRunner;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class WorkerClaimPollingConfigurationTest {

    private final ApplicationContextRunner base =
            new ApplicationContextRunner()

                    .withUserConfiguration(
                            WorkerClaimPollingConfiguration.class
                    );

    private ApplicationContextRunner configured() {

        var properties = mock(WorkerProperties.class);

        when(properties.id())
                .thenReturn("configured-claim-worker");

        when(properties.maxConcurrentJobs())
                .thenReturn(2);

        var startup = mock(
                WorkerStartupRegistration.class
        );

        when(startup.instanceId())
                .thenReturn(UUID.randomUUID());

        return base

                .withBean(
                        WorkerProperties.class,
                        () -> properties
                )

                .withBean(
                        WorkerStartupRegistration.class,
                        () -> startup
                )

                .withBean(
                        WorkerExecutionRuntime.class,
                        () -> mock(
                                WorkerExecutionRuntime.class
                        )
                )

                .withPropertyValues(

                        "taskmesh.worker.registration.enabled=true",

                        "taskmesh.worker.assignments.enabled=true",

                        "taskmesh.worker.results.enabled=true",

                        "taskmesh.worker.presence.enabled=true",

                        "taskmesh.worker.registration.secret="
                                + "a".repeat(64)
                );
    }

    @Test
    void shouldDisableClaimsByDefault() {

        base.run(context -> {

            assertThat(context).hasNotFailed();

            assertThat(context).doesNotHaveBean(
                    WorkerExecutionClaimClient.class
            );

            assertThat(context).doesNotHaveBean(
                    WorkerClaimPollingRuntime.class
            );
        });
    }

    @Test
    void shouldActivateClaimClientAndPollingRuntime() {

        configured()

                .withPropertyValues(
                        "taskmesh.worker.claims.enabled=true"
                )

                .run(context -> {

                    assertThat(context).hasNotFailed();

                    assertThat(context).hasSingleBean(
                            WorkerExecutionClaimClient.class
                    );

                    assertThat(context).hasSingleBean(
                            WorkerClaimPollingRuntime.class
                    );

                    var polling = context.getBean(
                            WorkerClaimPollingRuntime.class
                    );

                    assertThat(polling.lanes()).isEqualTo(2);
                });
    }

    @Test
    void shouldRejectClaimsWithoutPresenceInfrastructure() {

        configured()

                .withPropertyValues(

                        "taskmesh.worker.claims.enabled=true",

                        "taskmesh.worker.presence.enabled=false"
                )

                .run(context -> {

                    assertThat(context).hasFailed();

                    assertThat(context.getStartupFailure())

                            .hasRootCauseMessage(

                                    "Automatic claims require registration, "
                                            + "assignments, results and presence"
                            );
                });
    }

    @Test
    void shouldRejectInvalidPollingInterval() {

        configured()

                .withPropertyValues(

                        "taskmesh.worker.claims.enabled=true",

                        "taskmesh.worker.claims.poll-interval-ms=10"
                )

                .run(context -> {

                    assertThat(context).hasFailed();

                    assertThat(context.getStartupFailure())

                            .hasRootCauseMessage(
                                    "Invalid worker claim polling interval"
                            );
                });
    }
}
