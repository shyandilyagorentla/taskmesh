package com.taskmesh.backend.event;

import org.junit.jupiter.api.Test;

import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class OutboxPublisherConfigurationTest {

    private AnnotationConfigApplicationContext context(
            boolean enabled
    ) {

        var context =
                new AnnotationConfigApplicationContext();

        context.getEnvironment()
                .getPropertySources()
                .addFirst(
                        new MapPropertySource(
                                "publisher-test",
                                Map.of(
                                        "taskmesh.outbox.publisher.enabled",
                                        Boolean.toString(enabled),

                                        "taskmesh.outbox.publisher.initial-delay-ms",
                                        "60000"
                                )
                        )
                );

        context.registerBean(
                OutboxClaimService.class,
                () -> mock(OutboxClaimService.class)
        );

        context.registerBean(
                OutboxPublicationStateService.class,
                () -> mock(
                        OutboxPublicationStateService.class
                )
        );

        context.registerBean(
                OutboxKafkaPublisher.class,
                () -> mock(OutboxKafkaPublisher.class)
        );

        context.register(
                OutboxPublisherConfiguration.class
        );

        context.refresh();

        return context;
    }

    @Test
    void shouldNotCreateRuntimeWhenPublisherIsDisabled() {

        try (var context = context(false)) {

            assertTrue(
                    context.getBeansOfType(
                            OutboxPublisherRuntime.class
                    ).isEmpty()
            );

            verifyNoInteractions(
                    context.getBean(
                            OutboxClaimService.class
                    ),
                    context.getBean(
                            OutboxPublicationStateService.class
                    ),
                    context.getBean(
                            OutboxKafkaPublisher.class
                    )
            );
        }
    }

    @Test
    void shouldAutomaticallyStartAndStopEnabledRuntime() {

        var context = context(true);

        OutboxPublisherRuntime runtime;

        try (context) {

            runtime = context.getBean(
                    OutboxPublisherRuntime.class
            );

            assertTrue(runtime.isRunning());

            verifyNoInteractions(
                    context.getBean(
                            OutboxClaimService.class
                    ),
                    context.getBean(
                            OutboxKafkaPublisher.class
                    )
            );
        }

        assertFalse(runtime.isRunning());
    }
}
