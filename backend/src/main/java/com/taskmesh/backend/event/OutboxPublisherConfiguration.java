package com.taskmesh.backend.event;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
        prefix = "taskmesh.outbox.publisher",
        name = "enabled",
        havingValue = "true"
)
public class OutboxPublisherConfiguration {

    @Bean
    public OutboxPublisherRuntime outboxPublisherRuntime(
            OutboxClaimService claimService,
            OutboxPublicationStateService publicationState,
            OutboxKafkaPublisher publisher,

            @Value("${taskmesh.outbox.publisher.batch-size:25}")
            int batchSize,

            @Value("${taskmesh.outbox.publisher.worker-count:2}")
            int workerCount,

            @Value("${taskmesh.outbox.publisher.poll-interval-ms:1000}")
            long pollIntervalMs,

            @Value("${taskmesh.outbox.publisher.initial-delay-ms:1000}")
            long initialDelayMs,

            @Value("${taskmesh.outbox.publisher.claim-timeout-seconds:180}")
            int claimTimeoutSeconds,

            @Value("${taskmesh.outbox.publisher.shutdown-grace-ms:5000}")
            long shutdownGraceMs
    ) {

        return new OutboxPublisherRuntime(
                claimService,
                publicationState,
                publisher,
                batchSize,
                workerCount,
                pollIntervalMs,
                initialDelayMs,
                claimTimeoutSeconds,
                shutdownGraceMs
        );
    }
}
