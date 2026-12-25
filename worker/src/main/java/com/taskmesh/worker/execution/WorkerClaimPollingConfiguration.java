package com.taskmesh.worker.execution;

import com.taskmesh.worker.config.WorkerProperties;

import com.taskmesh.worker.registration
        .WorkerStartupRegistration;

import org.springframework.beans.factory.annotation.Value;

import org.springframework.boot.autoconfigure.condition
        .ConditionalOnProperty;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.time.Duration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
        prefix = "taskmesh.worker.claims",
        name = "enabled",
        havingValue = "true",
        matchIfMissing = false
)
public class WorkerClaimPollingConfiguration {

    @Bean(destroyMethod = "close")
    public WorkerExecutionClaimClient
    workerExecutionClaimClient(

            WorkerProperties properties,

            WorkerStartupRegistration startup,

            @Value("${taskmesh.worker.registration.enabled:false}")
            boolean registrationEnabled,

            @Value("${taskmesh.worker.assignments.enabled:false}")
            boolean assignmentsEnabled,

            @Value("${taskmesh.worker.results.enabled:false}")
            boolean resultsEnabled,

            @Value("${taskmesh.worker.presence.enabled:false}")
            boolean presenceEnabled,

            @Value("${taskmesh.worker.registration.backend-url:http://127.0.0.1:8093}")
            String backendUrl,

            @Value("${taskmesh.worker.registration.secret:}")
            String secret
    ) {

        if (!registrationEnabled
                || !assignmentsEnabled
                || !resultsEnabled
                || !presenceEnabled) {

            throw new IllegalStateException(
                    "Automatic claims require registration, "
                            + "assignments, results and presence"
            );
        }

        return new WorkerExecutionClaimClient(

                URI.create(backendUrl),

                properties.id(),

                startup.instanceId(),

                secret
        );
    }

    @Bean
    public WorkerClaimPollingRuntime
    workerClaimPollingRuntime(

            WorkerExecutionClaimClient client,

            WorkerExecutionRuntime runtime,

            WorkerProperties properties,

            @Value("${taskmesh.worker.claims.poll-interval-ms:500}")
            long intervalMs
    ) {

        return new WorkerClaimPollingRuntime(

                client,

                runtime,

                properties.maxConcurrentJobs(),

                Duration.ofMillis(intervalMs)
        );
    }
}
