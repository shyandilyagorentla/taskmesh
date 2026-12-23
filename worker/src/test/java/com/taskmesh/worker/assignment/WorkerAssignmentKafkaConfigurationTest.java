package com.taskmesh.worker.assignment;

import com.taskmesh.common.event.KafkaTopic;
import com.taskmesh.worker.config.WorkerProperties;

import org.apache.kafka.clients.consumer.ConsumerConfig;

import org.apache.kafka.common.serialization.StringDeserializer;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.runner
        .ApplicationContextRunner;

import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;

import org.springframework.kafka.listener.ContainerProperties;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.*;

class WorkerAssignmentKafkaConfigurationTest {

    private final WorkerAssignmentKafkaConfiguration
            configuration =
            new WorkerAssignmentKafkaConfiguration();

    private final WorkerProperties workerProperties =
            new WorkerProperties(
                    "worker-1",
                    "TaskMesh Worker 1",
                    2,
                    10
            );

    private static ConsumerFactory<String, String>
    consumerFactory() {

        return new DefaultKafkaConsumerFactory<>(
                Map.of(
                        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                        "127.0.0.1:19095",

                        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                        StringDeserializer.class,

                        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                        StringDeserializer.class,

                        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
                        false,

                        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                        "earliest",

                        ConsumerConfig.MAX_POLL_RECORDS_CONFIG,
                        1
                )
        );
    }

    private ApplicationContextRunner contextRunner() {

        return new ApplicationContextRunner()
                .withUserConfiguration(
                        WorkerAssignmentKafkaConfiguration.class
                )
                .withBean(
                        WorkerProperties.class,
                        () -> workerProperties
                )
                .withBean(
                        ConsumerFactory.class,
                        WorkerAssignmentKafkaConfigurationTest
                                ::consumerFactory
                );
    }

    @Test
    void shouldGenerateStableWorkerConsumerGroup() {

        var first =
                new WorkerAssignmentConsumerIdentity(
                        "worker-1"
                );

        var restarted =
                new WorkerAssignmentConsumerIdentity(
                        "worker-1"
                );

        assertEquals(
                "taskmesh-assignment-worker-v1-worker-1",
                first.groupId()
        );

        assertEquals(
                first.groupId(),
                restarted.groupId()
        );

        assertEquals(
                "taskmesh-assignment-worker-1",
                first.clientIdPrefix()
        );
    }

    @Test
    void shouldIsolateDifferentWorkerConsumerGroups() {

        var first =
                new WorkerAssignmentConsumerIdentity(
                        "worker-1"
                );

        var second =
                new WorkerAssignmentConsumerIdentity(
                        "worker-2"
                );

        assertNotEquals(
                first.groupId(),
                second.groupId()
        );

        assertNotEquals(
                first.clientIdPrefix(),
                second.clientIdPrefix()
        );
    }

    @Test
    void shouldRejectInvalidConsumerWorkerIdentities() {

        for (String workerId : List.of(
                "",
                " ",
                "worker 1",
                "../worker",
                "worker:1",
                "a".repeat(101)
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> new WorkerAssignmentConsumerIdentity(
                            workerId
                    )
            );
        }

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerAssignmentConsumerIdentity(
                        null
                )
        );
    }

    @Test
    void shouldConfigureManualSynchronousAcknowledgments() {

        var identity =
                new WorkerAssignmentConsumerIdentity(
                        "worker-1"
                );

        var factory = configuration
                .taskmeshAssignmentKafkaListenerContainerFactory(
                        consumerFactory(),
                        identity
                );

        var properties =
                factory.getContainerProperties();

        assertEquals(
                ContainerProperties.AckMode.MANUAL_IMMEDIATE,
                properties.getAckMode()
        );

        assertTrue(properties.isSyncCommits());

        assertFalse(properties.isAsyncAcks());

        assertEquals(
                identity.groupId(),
                properties.getGroupId()
        );
    }

    @Test
    void shouldCreateSingleConsumerWithoutStartingIt() {

        var identity =
                new WorkerAssignmentConsumerIdentity(
                        "worker-1"
                );

        var factory = configuration
                .taskmeshAssignmentKafkaListenerContainerFactory(
                        consumerFactory(),
                        identity
                );

        var container = factory.createContainer(
                KafkaTopic.ASSIGNMENTS.topicName()
        );

        assertEquals(1, container.getConcurrency());

        assertFalse(container.isAutoStartup());

        assertFalse(container.isRunning());

        assertEquals(
                identity.groupId(),
                container.getContainerProperties()
                        .getGroupId()
        );
    }

    @Test
    void shouldDisableAssignmentConfigurationByDefault() {

        contextRunner().run(context -> {

            assertThat(context).hasNotFailed();

            assertThat(context).doesNotHaveBean(
                    WorkerAssignmentConsumerIdentity.class
            );

            assertThat(context).doesNotHaveBean(
                    WorkerAssignmentKafkaConfiguration
                            .FACTORY_NAME
            );
        });
    }

    @Test
    void shouldRejectAssignmentConsumptionWithoutRegistration() {

        contextRunner()
                .withPropertyValues(
                        "taskmesh.worker.assignments.enabled=true",
                        "taskmesh.worker.registration.enabled=false"
                )
                .run(context -> {

                    assertThat(context).hasFailed();

                    assertThat(context.getStartupFailure())
                            .hasRootCauseInstanceOf(
                                    IllegalStateException.class
                            );
                });
    }

    @Test
    void shouldCreateAssignmentInfrastructureWhenEnabled() {

        contextRunner()
                .withPropertyValues(
                        "taskmesh.worker.assignments.enabled=true",
                        "taskmesh.worker.registration.enabled=true"
                )
                .run(context -> {

                    assertThat(context).hasNotFailed();

                    assertThat(context).hasSingleBean(
                            WorkerAssignmentConsumerIdentity.class
                    );

                    assertThat(context).hasBean(
                            WorkerAssignmentKafkaConfiguration
                                    .FACTORY_NAME
                    );

                    var identity = context.getBean(
                            WorkerAssignmentConsumerIdentity.class
                    );

                    assertEquals(
                            "taskmesh-assignment-worker-v1-worker-1",
                            identity.groupId()
                    );
                });
    }
}
