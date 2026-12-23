package com.taskmesh.worker.assignment;

import com.taskmesh.worker.config.WorkerProperties;

import com.taskmesh.worker.registration.WorkerLifecycleRuntime;
import com.taskmesh.worker.registration.WorkerStartupRegistration;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;

import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerAssignmentListenerConfigurationTest {

    @Test
    void shouldDisableCompleteAssignmentPipelineByDefault() {

        new ApplicationContextRunner()
                .withUserConfiguration(
                        WorkerAssignmentKafkaConfiguration.class,
                        WorkerAssignmentListenerConfiguration.class
                )
                .run(context -> {

                    assertThat(context).hasNotFailed();

                    assertThat(context).doesNotHaveBean(
                            WorkerAssignmentReceiptClient.class
                    );

                    assertThat(context).doesNotHaveBean(
                            WorkerAssignmentReceiver.class
                    );

                    assertThat(context).doesNotHaveBean(
                            WorkerAssignmentListenerRuntime.class
                    );
                });
    }

    @Test
    void shouldAssembleEnabledPipelineWithoutStartingConsumer() {

        var startup =
                mock(WorkerStartupRegistration.class);

        var lifecycle =
                mock(WorkerLifecycleRuntime.class);

        when(startup.instanceId())
                .thenReturn(UUID.randomUUID());

        var properties = new WorkerProperties(
                "worker-1",
                "TaskMesh Worker 1",
                2,
                10
        );

        new ApplicationContextRunner()
                .withUserConfiguration(
                        WorkerAssignmentKafkaConfiguration.class,
                        WorkerAssignmentListenerConfiguration.class
                )
                .withBean(
                        WorkerProperties.class,
                        () -> properties
                )
                .withBean(
                        WorkerStartupRegistration.class,
                        () -> startup
                )
                .withBean(
                        WorkerLifecycleRuntime.class,
                        () -> lifecycle
                )
                .withBean(
                        ConsumerFactory.class,
                        () -> new DefaultKafkaConsumerFactory<
                                String, String>(
                                Map.of(
                                        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                                        "127.0.0.1:19095",

                                        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                                        StringDeserializer.class,

                                        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                                        StringDeserializer.class,

                                        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
                                        false
                                )
                        )
                )
                .withPropertyValues(
                        "taskmesh.worker.assignments.enabled=true",
                        "taskmesh.worker.registration.enabled=true",
                        "taskmesh.worker.registration.secret="
                                + "a".repeat(64)
                )
                .run(context -> {

                    assertThat(context).hasNotFailed();

                    assertThat(context).hasSingleBean(
                            WorkerAssignmentReceiptClient.class
                    );

                    assertThat(context).hasSingleBean(
                            WorkerAssignmentReceiver.class
                    );

                    assertThat(context).hasSingleBean(
                            WorkerAssignmentListenerRuntime.class
                    );

                    var runtime = context.getBean(
                            WorkerAssignmentListenerRuntime.class
                    );

                    assertFalse(runtime.isConsuming());
                });
    }
}
