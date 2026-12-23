package com.taskmesh.worker.assignment;

import com.taskmesh.common.event.KafkaTopic;

import com.taskmesh.worker.config.WorkerProperties;

import com.taskmesh.worker.registration.WorkerLifecycleRuntime;
import com.taskmesh.worker.registration.WorkerStartupRegistration;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;

import java.net.URI;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
        prefix = "taskmesh.worker.assignments",
        name = "enabled",
        havingValue = "true"
)
public class WorkerAssignmentListenerConfiguration {

    @Bean(destroyMethod = "close")
    public WorkerAssignmentReceiptClient
    workerAssignmentReceiptClient(
            WorkerProperties properties,
            WorkerStartupRegistration startup,

            @Value("${taskmesh.worker.registration.backend-url:http://127.0.0.1:8093}")
            String backendUrl,

            @Value("${taskmesh.worker.registration.secret:}")
            String secret
    ) {

        return new WorkerAssignmentReceiptClient(
                URI.create(backendUrl),
                properties.id(),
                startup.instanceId(),
                secret
        );
    }

    @Bean
    public WorkerAssignmentReceiver workerAssignmentReceiver(
            WorkerProperties properties,
            WorkerStartupRegistration startup,
            WorkerLifecycleRuntime lifecycle,
            WorkerAssignmentReceiptClient receiptClient
    ) {

        return new WorkerAssignmentReceiver(
                properties.id(),
                startup.instanceId(),
                lifecycle::isOnline,
                receiptClient
        );
    }

    @Bean
    public WorkerAssignmentListenerRuntime
    workerAssignmentListenerRuntime(

            @Qualifier(
                    WorkerAssignmentKafkaConfiguration.FACTORY_NAME
            )
            ConcurrentKafkaListenerContainerFactory<
                    String, String> factory,

            WorkerAssignmentReceiver receiver,

            WorkerLifecycleRuntime lifecycle,

            WorkerAssignmentConsumerIdentity identity
    ) {

        var container = factory.createContainer(
                KafkaTopic.ASSIGNMENTS.topicName()
        );

        container.setBeanName(
                identity.clientIdPrefix()
        );

        return new WorkerAssignmentListenerRuntime(
                container,
                receiver,
                lifecycle
        );
    }
}
