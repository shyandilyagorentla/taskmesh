package com.taskmesh.worker.registration;

import com.taskmesh.worker.config.WorkerProperties;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.util.UUID;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
        prefix = "taskmesh.worker.registration",
        name = "enabled",
        havingValue = "true"
)
public class WorkerRegistrationConfiguration {

    @Bean(destroyMethod = "close")
    public WorkerRegistrationClient workerRegistrationClient(
            @Value("${taskmesh.worker.registration.backend-url:http://127.0.0.1:8093}")
            String backendUrl
    ) {

        return new WorkerRegistrationClient(
                URI.create(backendUrl)
        );
    }

    @Bean
    public WorkerStartupRegistration workerStartupRegistration(
            WorkerProperties properties,
            WorkerRegistrationClient client,

            @Value("${taskmesh.worker.registration.secret:}")
            String secret,

            @Value("${taskmesh.worker.registration.hostname:}")
            String hostname,

            @Value("${info.app.version:0.0.1-SNAPSHOT}")
            String softwareVersion,

            @Value("${taskmesh.worker.registration.previous-instance-id:}")
            String previousInstance
    ) {

        UUID previousInstanceId = null;

        if (!previousInstance.isBlank()) {

            try {

                previousInstanceId =
                        UUID.fromString(previousInstance);

            } catch (IllegalArgumentException exception) {

                throw new IllegalArgumentException(
                        "Invalid previous worker instance UUID"
                );
            }
        }

        return new WorkerStartupRegistration(
                properties,
                client,
                secret,
                hostname,
                softwareVersion,
                previousInstanceId
        );
    }

    @Bean
    public WorkerLifecycleRuntime workerLifecycleRuntime(
            WorkerStartupRegistration startup,
            WorkerRegistrationClient client,

            @Value("${taskmesh.worker.registration.secret:}")
            String secret
    ) {

        return new WorkerLifecycleRuntime(
                startup,
                client,
                secret
        );
    }
}
