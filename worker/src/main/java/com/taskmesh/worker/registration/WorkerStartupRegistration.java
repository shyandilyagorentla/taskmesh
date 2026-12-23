package com.taskmesh.worker.registration;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.worker.config.WorkerProperties;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Order(0)
public final class WorkerStartupRegistration
        implements ApplicationRunner {

    private static final Logger log =
            LoggerFactory.getLogger(
                    WorkerStartupRegistration.class
            );

    private final WorkerRegistrationClient client;

    private final String secret;

    private final UUID previousInstanceId;

    private final WorkerRegistrationClient
            .RegistrationRequest request;

    private volatile WorkerRegistrationClient
            .RegistrationResponse registration;

    public WorkerStartupRegistration(
            WorkerProperties properties,
            WorkerRegistrationClient client,
            String secret,
            String hostname,
            String softwareVersion
    ) {

        this(
                properties,
                client,
                secret,
                hostname,
                softwareVersion,
                null
        );
    }

    public WorkerStartupRegistration(
            WorkerProperties properties,
            WorkerRegistrationClient client,
            String secret,
            String hostname,
            String softwareVersion,
            UUID previousInstanceId
    ) {

        Objects.requireNonNull(properties);

        this.previousInstanceId = previousInstanceId;

        this.client = Objects.requireNonNull(client);

        if (secret == null
                || !secret.matches("[a-f0-9]{64}")) {

            throw new IllegalArgumentException(
                    "Worker registration requires a valid credential"
            );
        }

        this.secret = secret;

        String normalizedHostname =
                hostname == null || hostname.isBlank()
                        ? null
                        : hostname;

        this.request =
                new WorkerRegistrationClient.RegistrationRequest(
                        properties.id(),
                        UUID.randomUUID(),
                        properties.name(),
                        normalizedHostname,
                        softwareVersion,
                        properties.maxConcurrentJobs(),
                        properties.heartbeatIntervalSeconds(),
                        List.of(JobType.values())
                );
    }

    @Override
    public synchronized void run(
            ApplicationArguments arguments
    ) {

        if (registration != null) {

            return;
        }

        log.info(
                "Registering worker: workerId={}, instanceId={}",
                request.workerId(),
                request.instanceId()
        );

        // If registration fails, allow the exception
        // to propagate and abort application startup.
        registration = Objects.requireNonNull(
                previousInstanceId == null
                        ? client.register(request, secret)
                        : client.replace(
                                request,
                                secret,
                                previousInstanceId
                        )
        );

        log.info(
                "Worker registration completed: workerId={}, instanceId={}, registryId={}, status={}",
                registration.workerId(),
                registration.instanceId(),
                registration.id(),
                registration.status()
        );
    }

    WorkerRegistrationClient.RegistrationRequest request() {

        return request;
    }

    public UUID instanceId() {

        return request.instanceId();
    }

    public boolean isRegistered() {

        return registration != null;
    }

    public Optional<WorkerRegistrationClient.RegistrationResponse>
    registration() {

        return Optional.ofNullable(registration);
    }
}
