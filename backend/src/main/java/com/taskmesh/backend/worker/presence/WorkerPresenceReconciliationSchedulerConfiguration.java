package com.taskmesh.backend.worker.presence;

import org.springframework.beans.factory.annotation.Value;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ConditionalOnProperty(
        prefix = "taskmesh.worker.presence",
        name = {
                "enabled",
                "reconciliation.enabled"
        },
        havingValue = "true",
        matchIfMissing = false
)
public class WorkerPresenceReconciliationSchedulerConfiguration {

    @Bean
    public WorkerPresenceReconciliationScheduler
    workerPresenceReconciliationScheduler(
            WorkerPresenceReconciliationBatchService batches,

            @Value(
                    "${taskmesh.worker.presence.reconciliation.batch-size:10}"
            )
            int batchSize,

            @Value(
                    "${taskmesh.worker.presence.reconciliation.fixed-delay-ms:30000}"
            )
            long fixedDelayMs,

            @Value(
                    "${taskmesh.worker.presence.reconciliation.initial-delay-ms:30000}"
            )
            long initialDelayMs
    ) {

        if (fixedDelayMs <= 0) {

            throw new IllegalArgumentException(
                    "Reconciliation fixed delay must be greater than zero milliseconds"
            );
        }

        if (initialDelayMs < 0) {

            throw new IllegalArgumentException(
                    "Reconciliation initial delay must be non-negative"
            );
        }

        return new WorkerPresenceReconciliationScheduler(
                batches,
                batchSize
        );
    }
}
