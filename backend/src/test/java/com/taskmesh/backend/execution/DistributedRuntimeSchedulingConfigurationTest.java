package com.taskmesh.backend.execution;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.runner
        .ApplicationContextRunner;

import org.springframework.scheduling.annotation
        .ScheduledAnnotationBeanPostProcessor;

import static org.assertj.core.api.Assertions.assertThat;

import static org.mockito.Mockito.mock;

class DistributedRuntimeSchedulingConfigurationTest {

    private static final String PREFIX =
            "taskmesh.execution.distributed.runtime.";

    private final ApplicationContextRunner base =
            new ApplicationContextRunner()

                    .withUserConfiguration(
                            DistributedRuntimeSchedulingConfiguration.class
                    );

    private ApplicationContextRunner configured() {

        return base

                .withPropertyValues(

                        PREFIX + "enabled=true",

                        PREFIX + "initial-delay-ms=300000"
                )

                .withBean(

                        DistributedRuntimeSettings.class,

                        () -> new DistributedRuntimeSettings(

                                25,

                                25,

                                4,

                                1000L,

                                300000L
                        )
                )

                .withBean(

                        DistributedAssignmentRecoveryCoordinator.class,

                        () -> mock(
                                DistributedAssignmentRecoveryCoordinator.class
                        )
                )

                .withBean(

                        DistributedWorkerResultCoordinator.class,

                        () -> mock(
                                DistributedWorkerResultCoordinator.class
                        )
                )

                .withBean(

                        DistributedExecutionLeaseRecoveryCoordinator.class,

                        () -> mock(
                                DistributedExecutionLeaseRecoveryCoordinator.class
                        )
                )

                .withBean(

                        DistributedRetryReconciliationCoordinator.class,

                        () -> mock(
                                DistributedRetryReconciliationCoordinator.class
                        )
                )

                .withBean(

                        DistributedAssignmentDispatchCoordinator.class,

                        () -> mock(
                                DistributedAssignmentDispatchCoordinator.class
                        )
                );
    }

    @Test
    void shouldDisableSchedulingWhenPropertyIsMissing() {

        configured().run(context -> {

            assertThat(context).hasNotFailed();

            assertThat(context).doesNotHaveBean(
                    DistributedRuntimeScheduler.class
            );

            assertThat(context).doesNotHaveBean(
                    ScheduledAnnotationBeanPostProcessor.class
            );
        });
    }

    @Test
    void shouldDisableSchedulingWhenExplicitlyDisabled() {

        configured().withPropertyValues(

                PREFIX + "scheduling.enabled=false"

        ).run(context -> {

            assertThat(context).hasNotFailed();

            assertThat(context).doesNotHaveBean(
                    DistributedRuntimeScheduler.class
            );

            assertThat(context).doesNotHaveBean(
                    ScheduledAnnotationBeanPostProcessor.class
            );
        });
    }

    @Test
    void shouldRegisterSchedulerWhenExplicitlyEnabled() {

        configured().withPropertyValues(

                PREFIX + "scheduling.enabled=true"

        ).run(context -> {

            assertThat(context).hasNotFailed();

            assertThat(context).hasSingleBean(
                    DistributedRuntimeScheduler.class
            );

            assertThat(context).hasSingleBean(
                    ScheduledAnnotationBeanPostProcessor.class
            );
        });
    }

    @Test
    void shouldRejectSchedulingWithoutRuntimeActivation() {

        configured().withPropertyValues(

                PREFIX + "enabled=false",

                PREFIX + "scheduling.enabled=true"

        ).run(context -> {

            assertThat(context).hasFailed();

            assertThat(context.getStartupFailure())

                    .hasRootCauseMessage(

                            "Distributed scheduling requires "
                                    + "distributed runtime activation"
                    );
        });
    }

    @Test
    void shouldRequireValidatedRuntimeDependencies() {

        base.withPropertyValues(

                PREFIX + "enabled=true",

                PREFIX + "scheduling.enabled=true"

        ).run(context -> {

            assertThat(context).hasFailed();
        });
    }
}
