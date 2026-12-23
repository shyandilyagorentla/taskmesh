package com.taskmesh.backend.execution;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
        prefix = "taskmesh.execution",
        name = "enabled",
        havingValue = "true"
)
public class LocalExecutionPollingConfiguration {

    @Bean(
            initMethod = "start",
            destroyMethod = "close"
    )
    public LocalExecutionPoller localExecutionPoller(
            LocalExecutionProcessor processor,

            @Value("${taskmesh.execution.batch-size:25}")
            int batchSize,

            @Value("${taskmesh.execution.poll-interval-ms:500}")
            long intervalMs,

            @Value("${taskmesh.execution.initial-delay-ms:3000}")
            long initialDelayMs
    ) {

        return new LocalExecutionPoller(
                processor,
                batchSize,
                intervalMs,
                initialDelayMs
        );
    }
}
