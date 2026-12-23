package com.taskmesh.backend.worker.presence;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerPresenceReconciliationSchedulerConfigurationTest {

    private final ApplicationContextRunner runner =
            new ApplicationContextRunner()

                    .withUserConfiguration(
                            WorkerPresenceReconciliationSchedulerConfiguration.class
                    )

                    .withBean(
                            WorkerPresenceReconciliationBatchService.class,

                            () -> mock(
                                    WorkerPresenceReconciliationBatchService.class
                            )
                    )

                    .withPropertyValues(
                            "taskmesh.worker.presence.reconciliation.initial-delay-ms=3600000"
                    );

    @Test
    void shouldDisableSchedulerByDefault() {

        runner.run(context -> {

            assertTrue(
                    context.getBeansOfType(
                            WorkerPresenceReconciliationScheduler.class
                    ).isEmpty()
            );
        });
    }

    @Test
    void shouldDisableSchedulerWhenOnlyPresenceIsEnabled() {

        runner.withPropertyValues(
                "taskmesh.worker.presence.enabled=true"
        ).run(context -> {

            assertTrue(
                    context.getBeansOfType(
                            WorkerPresenceReconciliationScheduler.class
                    ).isEmpty()
            );
        });
    }

    @Test
    void shouldDisableSchedulerWhenOnlyReconciliationIsEnabled() {

        runner.withPropertyValues(
                "taskmesh.worker.presence.enabled=false",

                "taskmesh.worker.presence.reconciliation.enabled=true"

        ).run(context -> {

            assertTrue(
                    context.getBeansOfType(
                            WorkerPresenceReconciliationScheduler.class
                    ).isEmpty()
            );
        });
    }

    @Test
    void shouldEnableSchedulerWhenBothFeaturesAreEnabled() {

        runner.withPropertyValues(
                "taskmesh.worker.presence.enabled=true",

                "taskmesh.worker.presence.reconciliation.enabled=true"

        ).run(context -> {

            assertEquals(
                    1,

                    context.getBeansOfType(
                            WorkerPresenceReconciliationScheduler.class
                    ).size()
            );

            var batches = context.getBean(
                    WorkerPresenceReconciliationBatchService.class
            );

            // The long initial delay prevents background
            // execution during this configuration test.
            verifyNoInteractions(batches);
        });
    }

    @Test
    void shouldRejectInvalidBatchConfiguration() {

        runner.withPropertyValues(
                "taskmesh.worker.presence.enabled=true",

                "taskmesh.worker.presence.reconciliation.enabled=true",

                "taskmesh.worker.presence.reconciliation.batch-size=101"

        ).run(context -> {

            assertNotNull(
                    context.getStartupFailure()
            );
        });
    }

    @Test
    void shouldRejectNonPositiveFixedDelay() {

        for (long delay : new long[]{0L, -1L, -1000L}) {

            runner.withPropertyValues(
                    "taskmesh.worker.presence.enabled=true",

                    "taskmesh.worker.presence.reconciliation.enabled=true",

                    "taskmesh.worker.presence.reconciliation.fixed-delay-ms="
                            + delay

            ).run(context -> {

                assertNotNull(
                        context.getStartupFailure(),
                        "Fixed delay must be positive: " + delay
                );
            });
        }
    }

    @Test
    void shouldRejectNegativeInitialDelay() {

        for (long delay : new long[]{-1L, -1000L}) {

            runner.withPropertyValues(
                    "taskmesh.worker.presence.enabled=true",

                    "taskmesh.worker.presence.reconciliation.enabled=true",

                    "taskmesh.worker.presence.reconciliation.initial-delay-ms="
                            + delay

            ).run(context -> {

                assertNotNull(
                        context.getStartupFailure(),
                        "Initial delay must not be negative: " + delay
                );
            });
        }
    }

    @Test
    void shouldIgnoreInvalidDelaysWhenSchedulerDisabled() {

        runner.withPropertyValues(
                "taskmesh.worker.presence.enabled=true",

                "taskmesh.worker.presence.reconciliation.enabled=false",

                "taskmesh.worker.presence.reconciliation.fixed-delay-ms=0",

                "taskmesh.worker.presence.reconciliation.initial-delay-ms=-1000"

        ).run(context -> {

            assertNull(context.getStartupFailure());

            assertTrue(
                    context.getBeansOfType(
                            WorkerPresenceReconciliationScheduler.class
                    ).isEmpty()
            );

            verifyNoInteractions(
                    context.getBean(
                            WorkerPresenceReconciliationBatchService.class
                    )
            );
        });

        runner.withPropertyValues(
                "taskmesh.worker.presence.enabled=false",

                "taskmesh.worker.presence.reconciliation.enabled=true",

                "taskmesh.worker.presence.reconciliation.fixed-delay-ms=0",

                "taskmesh.worker.presence.reconciliation.initial-delay-ms=-1000"

        ).run(context -> {

            assertNull(context.getStartupFailure());

            assertTrue(
                    context.getBeansOfType(
                            WorkerPresenceReconciliationScheduler.class
                    ).isEmpty()
            );
        });
    }

    @Test
    void shouldAcceptValidDelayBoundaries() {

        runner.withPropertyValues(
                "taskmesh.worker.presence.enabled=true",

                "taskmesh.worker.presence.reconciliation.enabled=true",

                "taskmesh.worker.presence.reconciliation.fixed-delay-ms=1",

                "taskmesh.worker.presence.reconciliation.initial-delay-ms=3600000"

        ).run(context -> {

            assertNull(context.getStartupFailure());

            assertNotNull(
                    context.getBean(
                            WorkerPresenceReconciliationScheduler.class
                    )
            );

            verifyNoInteractions(
                    context.getBean(
                            WorkerPresenceReconciliationBatchService.class
                    )
            );
        });

        runner.withPropertyValues(
                "taskmesh.worker.presence.enabled=true",

                "taskmesh.worker.presence.reconciliation.enabled=true",

                "taskmesh.worker.presence.reconciliation.fixed-delay-ms=3600000",

                "taskmesh.worker.presence.reconciliation.initial-delay-ms=0"

        ).run(context -> {

            assertNull(context.getStartupFailure());

            assertNotNull(
                    context.getBean(
                            WorkerPresenceReconciliationScheduler.class
                    )
            );
        });
    }

    @Test
    void shouldRejectMalformedDelayConfiguration() {

        for (String property : new String[]{
                "fixed-delay-ms",
                "initial-delay-ms"
        }) {

            for (String invalid : new String[]{
                    "invalid",
                    "1.5",
                    "9223372036854775808"
            }) {

                runner.withPropertyValues(
                        "taskmesh.worker.presence.enabled=true",

                        "taskmesh.worker.presence.reconciliation.enabled=true",

                        "taskmesh.worker.presence.reconciliation."
                                + property + "=" + invalid

                ).run(context -> {

                    assertNotNull(
                            context.getStartupFailure(),
                            "Invalid configuration accepted: "
                                    + property + "=" + invalid
                    );
                });
            }
        }
    }
}
