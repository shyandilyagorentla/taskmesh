package com.taskmesh.worker.assignment;

import com.taskmesh.worker.config.WorkerProperties;

import org.springframework.beans.factory.annotation.Value;

import org.springframework.boot.autoconfigure.condition
        .ConditionalOnProperty;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import org.springframework.kafka.annotation.EnableKafka;

import org.springframework.kafka.config
        .ConcurrentKafkaListenerContainerFactory;

import org.springframework.kafka.core.ConsumerFactory;

import org.springframework.kafka.listener
        .CommonContainerStoppingErrorHandler;

import org.springframework.kafka.listener.ContainerProperties;

@EnableKafka
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
        prefix = "taskmesh.worker.assignments",
        name = "enabled",
        havingValue = "true"
)
public class WorkerAssignmentKafkaConfiguration {

    public static final String FACTORY_NAME =
            "taskmeshAssignmentKafkaListenerContainerFactory";

    @Bean
    public WorkerAssignmentConsumerIdentity
    workerAssignmentConsumerIdentity(
            WorkerProperties properties,

            @Value("${taskmesh.worker.registration.enabled:false}")
            boolean registrationEnabled
    ) {

        if (!registrationEnabled) {

            throw new IllegalStateException(
                    "Assignment consumption requires worker registration"
            );
        }

        return new WorkerAssignmentConsumerIdentity(
                properties.id()
        );
    }

    @Bean(name = FACTORY_NAME)
    @SuppressWarnings("unchecked")
    public ConcurrentKafkaListenerContainerFactory<String, String>
    taskmeshAssignmentKafkaListenerContainerFactory(
            ConsumerFactory<?, ?> consumerFactory,
            WorkerAssignmentConsumerIdentity identity
    ) {

        var factory =
                new ConcurrentKafkaListenerContainerFactory<
                        String, String>();

        factory.setConsumerFactory(
                (ConsumerFactory<String, String>)
                        consumerFactory
        );

        factory.setConcurrency(1);

        factory.setBatchListener(false);

        // Listeners will be started explicitly only
        // after the worker runtime is ready.
        factory.setAutoStartup(false);

        ContainerProperties properties =
                factory.getContainerProperties();

        properties.setGroupId(identity.groupId());

        properties.setClientId(
                identity.clientIdPrefix()
        );

        properties.setAckMode(
                ContainerProperties.AckMode.MANUAL_IMMEDIATE
        );

        properties.setSyncCommits(true);

        properties.setAsyncAcks(false);

        properties.setShutdownTimeout(30_000L);

        properties.setSyncCommitTimeout(
                java.time.Duration.ofSeconds(5)
        );

        properties.setStopImmediate(true);

        // Fail closed rather than silently skipping
        // assignments following an unhandled error.
        factory.setCommonErrorHandler(
                new CommonContainerStoppingErrorHandler()
        );

        return factory;
    }
}
