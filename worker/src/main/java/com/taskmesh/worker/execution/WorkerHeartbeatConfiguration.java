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
        prefix = "taskmesh.worker.presence",
        name = "enabled",
        havingValue = "true"
)
public class WorkerHeartbeatConfiguration {

    @Bean(destroyMethod = "close")
    public WorkerHeartbeatHttpClient workerHeartbeatHttpClient(
            WorkerProperties properties,
            WorkerStartupRegistration startup,

            @Value("${taskmesh.worker.registration.enabled:false}")
            boolean registrationEnabled,

            @Value("${taskmesh.worker.results.enabled:false}")
            boolean resultsEnabled,

            @Value("${taskmesh.worker.registration.backend-url:http://127.0.0.1:8093}")
            String backendUrl,

            @Value("${taskmesh.worker.registration.secret:}")
            String secret
    ) {

        if (!registrationEnabled || !resultsEnabled) {

            throw new IllegalStateException(
                    "Worker presence requires registration and execution result reporting"
            );
        }

        return new WorkerHeartbeatHttpClient(
                URI.create(backendUrl),
                properties.id(),
                startup.instanceId(),
                secret
        );
    }

    @Bean
    public WorkerHeartbeatSnapshotFactory
    workerHeartbeatSnapshotFactory(
            WorkerProperties properties,
            WorkerStartupRegistration startup,
            WorkerExecutionRuntime execution
    ) {

        return new WorkerHeartbeatSnapshotFactory(
                properties.id(),
                startup.instanceId(),
                properties.maxConcurrentJobs(),
                execution
        );
    }

    @Bean(destroyMethod = "close")
    public WorkerHeartbeatRuntime workerHeartbeatRuntime(
            WorkerProperties properties,
            WorkerHeartbeatSnapshotFactory factory,
            WorkerHeartbeatHttpClient client
    ) {

        return new WorkerHeartbeatRuntime(
                factory,
                client,
                properties.heartbeatIntervalSeconds()
        );
    }

    @Bean
    public WorkerHeartbeatLifecycle workerHeartbeatLifecycle(
            WorkerExecutionRuntime execution,
            WorkerHeartbeatRuntime heartbeat
    ) {

        return new WorkerHeartbeatLifecycle(
                execution,
                heartbeat
        );
    }
}
