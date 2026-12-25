package com.taskmesh.backend.execution;

import org.junit.jupiter.api.Test;

import org.springframework.boot.autoconfigure
        .AutoConfigurations;

import org.springframework.boot.test.context.runner
        .ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class DistributedRuntimeConfigurationTest {

    private static final String PREFIX =
            "taskmesh.execution.distributed.runtime.";

    private final ApplicationContextRunner runner =
            new ApplicationContextRunner()

                    .withConfiguration(

                            AutoConfigurations.of(
                                    DistributedRuntimeConfiguration.class
                            )
                    )
                    .withBean(
                            DistributedAssignmentIntentExpirationService.class,
                            () -> org.mockito.Mockito.mock(
                                    DistributedAssignmentIntentExpirationService.class
                            )
                    )
                    .withBean(
                            DistributedAssignmentIntentObsolescenceService.class,
                            () -> org.mockito.Mockito.mock(
                                    DistributedAssignmentIntentObsolescenceService.class
                            )
                    )
                    .withBean(
                            DistributedAssignmentOutboxRecoveryService.class,
                            () -> org.mockito.Mockito.mock(
                                    DistributedAssignmentOutboxRecoveryService.class
                            )
                    )
                    .withBean(
                            DistributedWorkerResultDiscoveryService.class,
                            () -> org.mockito.Mockito.mock(
                                    DistributedWorkerResultDiscoveryService.class
                            )
                    )
                    .withBean(
                            DistributedWorkerResultApplicationService.class,
                            () -> org.mockito.Mockito.mock(
                                    DistributedWorkerResultApplicationService.class
                            )
                    )
                    .withBean(
                            DistributedExecutionLeaseRecoveryDiscoveryService.class,
                            () -> org.mockito.Mockito.mock(
                                    DistributedExecutionLeaseRecoveryDiscoveryService.class
                            )
                    )
                    .withBean(
                            DistributedExecutionLeaseRecoveryService.class,
                            () -> org.mockito.Mockito.mock(
                                    DistributedExecutionLeaseRecoveryService.class
                            )
                    )
                    .withBean(
                            DistributedExecutionRetryService.class,
                            () -> org.mockito.Mockito.mock(
                                    DistributedExecutionRetryService.class
                            )
                    )
                    .withBean(
                            DistributedWorkerResultReconciliationService.class,
                            () -> org.mockito.Mockito.mock(
                                    DistributedWorkerResultReconciliationService.class
                            )
                    )
                    .withBean(
                            DistributedAssignmentPlanningService.class,
                            () -> org.mockito.Mockito.mock(
                                    DistributedAssignmentPlanningService.class
                            )
                    )
                    .withBean(
                            DistributedAssignmentDispatchService.class,
                            () -> org.mockito.Mockito.mock(
                                    DistributedAssignmentDispatchService.class
                            )
                    );

    private ApplicationContextRunner enabledRunner() {

        return runner.withPropertyValues(

                PREFIX + "enabled=true",

                "taskmesh.execution.distributed.enabled=true",

                "taskmesh.worker.presence.enabled=true",

                "taskmesh.outbox.publisher.enabled=true",

                "taskmesh.execution.enabled=false"
        );
    }

    @Test
    void shouldDisableRuntimeWhenActivationPropertyIsMissing() {

        runner.run(context -> {

            assertThat(context).hasNotFailed();

            assertThat(context).doesNotHaveBean(
                    DistributedRuntimeSettings.class
            );

            assertThat(context).doesNotHaveBean(
                    DistributedRuntimeBatchProcessor.class
            );

            assertThat(context).doesNotHaveBean(
                    DistributedAssignmentRecoveryCoordinator.class
            );

            assertThat(context).doesNotHaveBean(
                    DistributedWorkerResultCoordinator.class
            );

            assertThat(context).doesNotHaveBean(
                    DistributedExecutionLeaseRecoveryCoordinator.class
            );

            assertThat(context).doesNotHaveBean(
                    DistributedRetryReconciliationCoordinator.class
            );

            assertThat(context).doesNotHaveBean(
                    DistributedAssignmentDispatchCoordinator.class
            );
        });
    }

    @Test
    void shouldPreserveLocalExecutionWhenRuntimeIsDisabled() {

        runner.withPropertyValues(

                PREFIX + "enabled=false",

                "taskmesh.execution.enabled=true"

        ).run(context -> {

            assertThat(context).hasNotFailed();

            assertThat(context).doesNotHaveBean(
                    DistributedRuntimeSettings.class
            );

            assertThat(context).doesNotHaveBean(
                    DistributedRuntimeBatchProcessor.class
            );

            assertThat(context).doesNotHaveBean(
                    DistributedAssignmentRecoveryCoordinator.class
            );

            assertThat(context).doesNotHaveBean(
                    DistributedWorkerResultCoordinator.class
            );

            assertThat(context).doesNotHaveBean(
                    DistributedExecutionLeaseRecoveryCoordinator.class
            );

            assertThat(context).doesNotHaveBean(
                    DistributedRetryReconciliationCoordinator.class
            );

            assertThat(context).doesNotHaveBean(
                    DistributedAssignmentDispatchCoordinator.class
            );
        });
    }

    @Test
    void shouldCreateDefaultRuntimeSettings() {

        enabledRunner().run(context -> {

            assertThat(context).hasNotFailed();

            assertThat(context).hasSingleBean(
                    DistributedRuntimeSettings.class
            );

            assertThat(context).hasSingleBean(
                    DistributedRuntimeBatchProcessor.class
            );

            assertThat(context).hasSingleBean(
                    DistributedAssignmentRecoveryCoordinator.class
            );

            assertThat(context).hasSingleBean(
                    DistributedWorkerResultCoordinator.class
            );

            assertThat(context).hasSingleBean(
                    DistributedExecutionLeaseRecoveryCoordinator.class
            );

            assertThat(context).hasSingleBean(
                    DistributedRetryReconciliationCoordinator.class
            );

            assertThat(context).hasSingleBean(
                    DistributedAssignmentDispatchCoordinator.class
            );

            var settings = context.getBean(
                    DistributedRuntimeSettings.class
            );

            assertThat(settings).isEqualTo(

                    new DistributedRuntimeSettings(

                            25,

                            25,

                            4,

                            1000L,

                            3000L
                    )
            );
        });
    }

    @Test
    void shouldBindCustomRuntimeSettings() {

        enabledRunner().withPropertyValues(

                PREFIX + "batch-size=10",

                PREFIX + "worker-search-limit=40",

                PREFIX + "max-pages-per-tick=3",

                PREFIX + "fixed-delay-ms=2500",

                PREFIX + "initial-delay-ms=5000"

        ).run(context -> {

            assertThat(context).hasNotFailed();

            assertThat(

                    context.getBean(
                            DistributedRuntimeSettings.class
                    )

            ).isEqualTo(

                    new DistributedRuntimeSettings(

                            10,

                            40,

                            3,

                            2500L,

                            5000L
                    )
            );
        });
    }

    @Test
    void shouldRejectSimultaneousLocalExecution() {

        enabledRunner().withPropertyValues(

                "taskmesh.execution.enabled=true"

        ).run(context -> {

            assertThat(context).hasFailed();

            assertThat(context.getStartupFailure())

                    .hasRootCauseMessage(

                            "Distributed runtime cannot operate "
                                    + "with the local execution engine enabled"
                    );
        });
    }

    @Test
    void shouldRequireDistributedExecutionServices() {

        assertActivationFailure(

                "taskmesh.execution.distributed.enabled",

                "Distributed runtime requires "
                        + "taskmesh.execution.distributed.enabled=true"
        );
    }

    @Test
    void shouldRequireWorkerPresence() {

        assertActivationFailure(

                "taskmesh.worker.presence.enabled",

                "Distributed runtime requires "
                        + "taskmesh.worker.presence.enabled=true"
        );
    }

    @Test
    void shouldRequireOutboxPublisher() {

        assertActivationFailure(

                "taskmesh.outbox.publisher.enabled",

                "Distributed runtime requires "
                        + "taskmesh.outbox.publisher.enabled=true"
        );
    }

    @Test
    void shouldRejectInvalidBatchSizes() {

        assertInvalidSetting(

                "batch-size",

                "Runtime batch size must be between 1 and 100",

                "0",

                "-1",

                "101"
        );
    }

    @Test
    void shouldRejectInvalidWorkerSearchLimits() {

        assertInvalidSetting(

                "worker-search-limit",

                "Runtime worker search limit must be between 1 and 100",

                "0",

                "-1",

                "101"
        );
    }

    @Test
    void shouldRejectInvalidPageBudgets() {

        assertInvalidSetting(

                "max-pages-per-tick",

                "Runtime pages per tick must be between 1 and 20",

                "0",

                "-1",

                "21"
        );
    }

    @Test
    void shouldRejectInvalidFixedDelays() {

        assertInvalidSetting(

                "fixed-delay-ms",

                "Runtime fixed delay must be between 100 and 60000",

                "0",

                "99",

                "60001"
        );
    }

    @Test
    void shouldRejectInvalidInitialDelays() {

        assertInvalidSetting(

                "initial-delay-ms",

                "Runtime initial delay must be between 0 and 300000",

                "-1",

                "300001"
        );
    }

    @Test
    void shouldAcceptRuntimeSettingBoundaries() {

        enabledRunner().withPropertyValues(

                PREFIX + "batch-size=1",

                PREFIX + "worker-search-limit=1",

                PREFIX + "max-pages-per-tick=1",

                PREFIX + "fixed-delay-ms=100",

                PREFIX + "initial-delay-ms=0"

        ).run(context -> {

            assertThat(context).hasNotFailed();

            assertThat(

                    context.getBean(
                            DistributedRuntimeSettings.class
                    )

            ).isEqualTo(

                    new DistributedRuntimeSettings(

                            1,

                            1,

                            1,

                            100L,

                            0L
                    )
            );
        });

        enabledRunner().withPropertyValues(

                PREFIX + "batch-size=100",

                PREFIX + "worker-search-limit=100",

                PREFIX + "max-pages-per-tick=20",

                PREFIX + "fixed-delay-ms=60000",

                PREFIX + "initial-delay-ms=300000"

        ).run(context -> {

            assertThat(context).hasNotFailed();

            assertThat(

                    context.getBean(
                            DistributedRuntimeSettings.class
                    )

            ).isEqualTo(

                    new DistributedRuntimeSettings(

                            100,

                            100,

                            20,

                            60000L,

                            300000L
                    )
            );
        });
    }

    private void assertActivationFailure(

            String property,

            String message

    ) {

        enabledRunner().withPropertyValues(

                property + "=false"

        ).run(context -> {

            assertThat(context).hasFailed();

            assertThat(context.getStartupFailure())

                    .hasRootCauseMessage(message);
        });
    }

    private void assertInvalidSetting(

            String property,

            String message,

            String... values

    ) {

        for (String value : values) {

            enabledRunner().withPropertyValues(

                    PREFIX + property + "=" + value

            ).run(context -> {

                assertThat(context).hasFailed();

                assertThat(context.getStartupFailure())

                        .hasRootCauseMessage(message);
            });
        }
    }
}
