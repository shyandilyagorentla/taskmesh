package com.taskmesh.backend.execution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.boot.autoconfigure.condition
        .ConditionalOnProperty;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import org.springframework.core.env.Environment;

import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Scheduling is independently opt-in.
 *
 * Runtime settings and coordinator dependencies must
 * already have been validated and initialized.
 */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ConditionalOnProperty(

        prefix = "taskmesh.execution.distributed.runtime",

        name = "scheduling.enabled",

        havingValue = "true",

        matchIfMissing = false
)
public class DistributedRuntimeSchedulingConfiguration {

    private static final Logger log =
            LoggerFactory.getLogger(
                    DistributedRuntimeSchedulingConfiguration.class
            );

    @Bean
    public DistributedRuntimeScheduler
    distributedRuntimeScheduler(

            Environment environment,

            DistributedRuntimeSettings settings,

            DistributedAssignmentRecoveryCoordinator assignments,

            DistributedWorkerResultCoordinator results,

            DistributedExecutionLeaseRecoveryCoordinator leases,

            DistributedRetryReconciliationCoordinator retries,

            DistributedAssignmentDispatchCoordinator dispatch

    ) {

        boolean runtimeEnabled = environment.getProperty(

                "taskmesh.execution.distributed.runtime.enabled",

                Boolean.class,

                false
        );

        if (!runtimeEnabled) {

            throw new IllegalStateException(

                    "Distributed scheduling requires "
                            + "distributed runtime activation"
            );
        }

        log.info(

                "Distributed runtime scheduling enabled: "
                        + "fixedDelayMs={}, initialDelayMs={}, "
                        + "batchSize={}, maxPagesPerTick={}",

                settings.fixedDelayMs(),

                settings.initialDelayMs(),

                settings.batchSize(),

                settings.maxPagesPerTick()
        );

        return new DistributedRuntimeScheduler(

                assignments,

                results,

                leases,

                retries,

                dispatch
        );
    }
}
