package com.taskmesh.backend.event;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;

@EnableKafka
@Configuration(proxyBeanMethods = false)
public class LifecycleKafkaConsumerConfiguration {

    @Bean
    @SuppressWarnings("unchecked")
    public ConcurrentKafkaListenerContainerFactory<String, String>
    taskmeshLifecycleKafkaListenerContainerFactory(
            ConsumerFactory<?, ?> consumerFactory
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
        factory.setAutoStartup(false);

        factory.getContainerProperties().setAckMode(
                ContainerProperties.AckMode.MANUAL_IMMEDIATE
        );

        factory.getContainerProperties()
                .setSyncCommits(true);

        factory.getContainerProperties()
                .setAsyncAcks(false);

        // Fail closed until the dedicated retry and
        // redelivery policy is implemented.
        factory.setCommonErrorHandler(
                new CommonContainerStoppingErrorHandler()
        );

        return factory;
    }
}
