package com.taskmesh.worker.execution;

import com.taskmesh.common.execution.handler.DefaultJobHandlers;

import com.taskmesh.worker.config.WorkerProperties;
import com.taskmesh.worker.registration.WorkerStartupRegistration;
import com.taskmesh.worker.registration.WorkerLifecycleRuntime;

import org.springframework.beans.factory.annotation.Value;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
        prefix = "taskmesh.worker.results",
        name = "enabled",
        havingValue = "true"
)
public class WorkerExecutionRuntimeConfiguration {

    @Bean
    public WorkerExecutionRuntime workerExecutionRuntime(
            WorkerProperties properties,
            WorkerStartupRegistration startup,
            WorkerLifecycleRuntime lifecycle,
            WorkerResultReportingClient client,

            @Value("${taskmesh.worker.results.pending-capacity:16}")
            int pendingCapacity,

            @Value("${taskmesh.worker.results.retry-batch:8}")
            int retryBatch,

            @Value("${taskmesh.worker.results.retry-interval-ms:500}")
            long retryIntervalMs
    ) {

        var pending =
                new WorkerPendingResults(
                        pendingCapacity
                );

        var engine = new WorkerExecutionEngine(
                properties.id(),
                startup.instanceId(),
                properties.maxConcurrentJobs(),
                DefaultJobHandlers.createRegistry()
        );

        try {

            var coordinator =
                    new WorkerExecutionCoordinator(
                            engine,
                            pending,
                            client
                    );

            var processor =
                    new WorkerResultRetryProcessor(
                            pending,
                            client,
                            retryBatch
                    );

            var retryRuntime =
                    new WorkerResultRetryRuntime(
                            processor,
                            Duration.ofMillis(
                                    retryIntervalMs
                            )
                    );

            return new WorkerExecutionRuntime(
                    engine,
                    pending,
                    coordinator,
                    retryRuntime,
                    lifecycle
            );

        } catch (RuntimeException exception) {

            engine.close();

            throw exception;
        }
    }
}
