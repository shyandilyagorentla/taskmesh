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
public class WorkerResultReportingConfiguration {

    @Bean(destroyMethod = "close")
    public WorkerResultReportingClient workerResultReportingClient(
            WorkerProperties properties,
            WorkerStartupRegistration startup,

            @Value("${taskmesh.worker.registration.enabled:false}")
            boolean registrationEnabled,

            @Value("${taskmesh.worker.registration.backend-url:http://localhost:8093}")
            String backendUrl,

            @Value("${taskmesh.worker.registration.secret:}")
            String secret
    ) {

        if (!registrationEnabled) {

            throw new IllegalStateException(
                    "Result reporting requires worker registration"
            );
        }

        return new WorkerResultReportingClient(
                URI.create(backendUrl),
                properties.id(),
                startup.instanceId(),
                secret
        );
    }
}
