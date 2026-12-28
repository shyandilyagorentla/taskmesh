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
import java.time.Clock;
import java.net.URI;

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
            long retryIntervalMs,

            @Value("${taskmesh.worker.logs.enabled:false}")
            boolean logsEnabled,

            @Value("${taskmesh.worker.logs.capacity:32}")
            int logCapacity,

            @Value("${taskmesh.worker.logs.max-attempts:8}")
            int logMaxAttempts,

            @Value("${taskmesh.worker.logs.retry-interval-ms:500}")
            long logRetryIntervalMs,

            @Value("${taskmesh.worker.registration.backend-url:http://localhost:8093}")
            String backendUrl,

            @Value("${taskmesh.worker.registration.secret:}")
            String secret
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

        WorkerExecutionLogRuntime logRuntime = null;

        WorkerExecutionLogHttpClient logClient = null;

        try {

            WorkerExecutionLogBuffer logBuffer = null;

            if (logsEnabled) {

                logBuffer = new WorkerExecutionLogBuffer(
                        logCapacity
                );

                logClient = new WorkerExecutionLogHttpClient(
                        URI.create(backendUrl),
                        properties.id(),
                        startup.instanceId(),
                        secret
                );

                logRuntime = new WorkerExecutionLogRuntime(
                        logBuffer,
                        logClient,
                        logMaxAttempts,
                        Duration.ofMillis(logRetryIntervalMs)
                );
            }

            var coordinator =
                    new WorkerExecutionCoordinator(
                            engine,
                            pending,
                            client::report,
                            Clock.systemUTC(),
                            logBuffer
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
                    lifecycle,
                    Duration.ofSeconds(30),
                    Duration.ofSeconds(5),
                    Duration.ofSeconds(20),
                    Duration.ofSeconds(5),
                    logRuntime
            );

        } catch (RuntimeException exception) {

            try {

                if (logRuntime != null) {

                    logRuntime.close();

                } else if (logClient != null) {

                    logClient.close();
                }

            } finally {

                engine.close();
            }

            throw exception;
        }
    }
}
