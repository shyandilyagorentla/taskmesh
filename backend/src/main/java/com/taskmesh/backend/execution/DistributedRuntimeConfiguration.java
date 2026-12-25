package com.taskmesh.backend.execution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.boot.autoconfigure.condition
        .ConditionalOnProperty;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import org.springframework.core.env.Environment;

/**
 * Activates runtime coordination only when the required
 * infrastructure and ownership services are enabled.
 *
 * Scheduling itself is introduced separately.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed.runtime",
        name = "enabled",
        havingValue = "true",
        matchIfMissing = false
)
public class DistributedRuntimeConfiguration {

    private static final Logger log =
            LoggerFactory.getLogger(
                    DistributedRuntimeConfiguration.class
            );

    private static final String PREFIX =
            "taskmesh.execution.distributed.runtime.";

    @Bean
    public DistributedRuntimeSettings
    distributedRuntimeSettings(Environment environment) {

        requireEnabled(

                environment,

                "taskmesh.execution.distributed.enabled"
        );

        requireEnabled(

                environment,

                "taskmesh.worker.presence.enabled"
        );

        requireEnabled(

                environment,

                "taskmesh.outbox.publisher.enabled"
        );

        if (enabled(

                environment,

                "taskmesh.execution.enabled"
        )) {

            throw new IllegalStateException(

                    "Distributed runtime cannot operate "
                            + "with the local execution engine enabled"
            );
        }

        var settings = new DistributedRuntimeSettings(

                environment.getProperty(

                        PREFIX + "batch-size",

                        Integer.class,

                        25
                ),

                environment.getProperty(

                        PREFIX + "worker-search-limit",

                        Integer.class,

                        25
                ),

                environment.getProperty(

                        PREFIX + "max-pages-per-tick",

                        Integer.class,

                        4
                ),

                environment.getProperty(

                        PREFIX + "fixed-delay-ms",

                        Long.class,

                        1000L
                ),

                environment.getProperty(

                        PREFIX + "initial-delay-ms",

                        Long.class,

                        3000L
                )
        );

        log.info(

                "Distributed runtime configuration validated: "
                        + "batchSize={}, workerSearchLimit={}, "
                        + "maxPagesPerTick={}, fixedDelayMs={}, "
                        + "initialDelayMs={}",

                settings.batchSize(),

                settings.workerSearchLimit(),

                settings.maxPagesPerTick(),

                settings.fixedDelayMs(),

                settings.initialDelayMs()
        );

        return settings;
    }


    @Bean
    public DistributedRuntimeBatchProcessor
    distributedRuntimeBatchProcessor(
            DistributedRuntimeSettings settings
    ) {

        return new DistributedRuntimeBatchProcessor(
                settings
        );
    }


    @Bean
    public DistributedAssignmentRecoveryCoordinator
    distributedAssignmentRecoveryCoordinator(
            DistributedRuntimeSettings settings,
            DistributedRuntimeBatchProcessor processor,
            DistributedAssignmentIntentExpirationService expiration,
            DistributedAssignmentIntentObsolescenceService obsolescence,
            DistributedAssignmentOutboxRecoveryService outbox
    ) {

        return new DistributedAssignmentRecoveryCoordinator(

                settings,

                processor,

                expiration,

                obsolescence,

                outbox
        );
    }


    @Bean
    public DistributedWorkerResultCoordinator
    distributedWorkerResultCoordinator(

            DistributedRuntimeBatchProcessor processor,

            DistributedWorkerResultDiscoveryService discovery,

            DistributedWorkerResultApplicationService application

    ) {

        return new DistributedWorkerResultCoordinator(

                processor,

                discovery,

                application
        );
    }


    @Bean
    public DistributedExecutionLeaseRecoveryCoordinator
    distributedExecutionLeaseRecoveryCoordinator(

            DistributedRuntimeBatchProcessor processor,

            DistributedExecutionLeaseRecoveryDiscoveryService discovery,

            DistributedExecutionLeaseRecoveryService recovery

    ) {

        return new DistributedExecutionLeaseRecoveryCoordinator(

                processor,

                discovery,

                recovery
        );
    }


    @Bean
    public DistributedRetryReconciliationCoordinator
    distributedRetryReconciliationCoordinator(

            DistributedRuntimeBatchProcessor processor,

            DistributedExecutionRetryService retry,

            DistributedWorkerResultDiscoveryService discovery,

            DistributedWorkerResultReconciliationService reconciliation

    ) {

        return new DistributedRetryReconciliationCoordinator(

                processor,

                retry,

                discovery,

                reconciliation
        );
    }


    @Bean
    public DistributedAssignmentDispatchCoordinator
    distributedAssignmentDispatchCoordinator(

            DistributedRuntimeSettings settings,

            DistributedRuntimeBatchProcessor processor,

            DistributedAssignmentPlanningService planning,

            DistributedAssignmentDispatchService dispatch

    ) {

        return new DistributedAssignmentDispatchCoordinator(

                settings,

                processor,

                planning,

                dispatch
        );
    }

    private static boolean enabled(

            Environment environment,

            String property

    ) {

        return environment.getProperty(

                property,

                Boolean.class,

                false
        );
    }

    private static void requireEnabled(

            Environment environment,

            String property

    ) {

        if (!enabled(environment, property)) {

            throw new IllegalStateException(

                    "Distributed runtime requires "

                            + property

                            + "=true"
            );
        }
    }
}
