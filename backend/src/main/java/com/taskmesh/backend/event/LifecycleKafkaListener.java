package com.taskmesh.backend.event;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.Objects;

@Component
public class LifecycleKafkaListener {

    public static final String CONSUMER_NAME =
            "taskmesh-lifecycle-inbox-v1";

    public static final String LISTENER_ID =
            "taskmesh-lifecycle-listener";

    private static final Logger log =
            LoggerFactory.getLogger(
                    LifecycleKafkaListener.class
            );

    private final IdempotentEventConsumer consumer;

    private final LifecycleConsumerRetryPolicy retryPolicy =
            new LifecycleConsumerRetryPolicy();

    public LifecycleKafkaListener(
            IdempotentEventConsumer consumer
    ) {
        this.consumer = consumer;
    }

    @KafkaListener(
            id = LISTENER_ID,
            groupId = CONSUMER_NAME,
            topics = {
                    "taskmesh.jobs.v1",
                    "taskmesh.schedules.v1",
                    "taskmesh.executions.v1"
            },
            containerFactory =
                    "taskmeshLifecycleKafkaListenerContainerFactory",
            autoStartup =
                    "${taskmesh.kafka.lifecycle-consumer.enabled:false}",
            properties = {
                    "enable.auto.commit=false",
                    "auto.offset.reset=earliest"
            }
    )
    public void receive(
            ConsumerRecord<String, String> record,
            Acknowledgment acknowledgment
    ) {

        Objects.requireNonNull(record);
        Objects.requireNonNull(acknowledgment);

        var result = retryPolicy.execute(
                () -> consumer.process(
                CONSUMER_NAME,
                record.topic(),
                record.key(),
                record.partition(),
                record.offset(),
                record.value(),
                event -> {
                    // Durable lifecycle receipt only.
                    //
                    // Domain-specific consumers will
                    // supply transactional handlers
                    // in subsequent phases.
                }
        ));

        // The proxied transactional service has returned.
        // Its independent database transaction has committed.
        acknowledgment.acknowledge();

        log.debug(
                "Lifecycle event consumed: topic={}, partition={}, offset={}, result={}",
                record.topic(),
                record.partition(),
                record.offset(),
                result
        );
    }
}
