package com.taskmesh.worker.execution;

import com.taskmesh.worker.config.WorkerProperties;
import com.taskmesh.worker.registration.WorkerStartupRegistration;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
        prefix = "taskmesh.worker.results",
        name = "enabled",
        havingValue = "true"
)
public class WorkerCancellationConfiguration {

    @Bean
    @ConditionalOnProperty(
            prefix = "taskmesh.worker.cancellation",
            name = "enabled",
            havingValue = "true",
            matchIfMissing = true
    )
    public WorkerCancellationRuntime workerCancellationRuntime(
            WorkerProperties properties,
            WorkerStartupRegistration startup,
            WorkerExecutionRuntime execution,

            @Value("${taskmesh.worker.registration.enabled:false}")
            boolean registrationEnabled,

            @Value("${taskmesh.worker.registration.backend-url:http://127.0.0.1:8093}")
            String backendUrl,

            @Value("${taskmesh.worker.registration.secret:}")
            String secret,

            @Value("${taskmesh.worker.cancellation.interval-ms:500}")
            long intervalMs
    ) {

        if (!registrationEnabled) {

            throw new IllegalStateException(
                    "Cancellation polling requires worker registration"
            );
        }

        var client = new WorkerCancellationHttpClient(
                URI.create(backendUrl),
                properties.id(),
                startup.instanceId(),
                secret
        );

        try {

            return new WorkerCancellationRuntime(
                    execution,
                    client,
                    intervalMs
            );

        } catch (RuntimeException exception) {

            client.close();

            throw exception;
        }
    }
}
