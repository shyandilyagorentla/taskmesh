package com.taskmesh.backend.execution;

import org.junit.jupiter.api.Test;

import org.springframework.context.annotation
        .AnnotationConfigApplicationContext;

import org.springframework.core.env.MapPropertySource;

import java.util.Map;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class LocalExecutionPollingConfigurationTest {

    @Test
    void shouldDisableAutomaticProcessorByDefault() {

        try (var context =
                new AnnotationConfigApplicationContext()) {

            context.getEnvironment()
                    .getPropertySources()
                    .addFirst(
                            new MapPropertySource(
                                    "execution-test",
                                    Map.of(
                                            "taskmesh.execution.enabled",
                                            "false"
                                    )
                            )
                    );

            context.register(
                    LocalExecutionPollingConfiguration.class
            );

            context.refresh();

            assertTrue(
                    context.getBeansOfType(
                            LocalExecutionPoller.class
                    ).isEmpty()
            );
        }
    }

    @Test
    void shouldAutomaticallyInvokeProcessorWhenEnabled()
            throws Exception {

        CountDownLatch invoked =
                new CountDownLatch(1);

        var processor =
                mock(LocalExecutionProcessor.class);

        when(processor.processNext(10))
                .thenAnswer(invocation -> {

                    invoked.countDown();

                    return LocalExecutionProcessor
                            .Result.IDLE;
                });

        try (var context =
                new AnnotationConfigApplicationContext()) {

            context.getEnvironment()
                    .getPropertySources()
                    .addFirst(
                            new MapPropertySource(
                                    "execution-test",
                                    Map.of(
                                            "taskmesh.execution.enabled",
                                            "true",

                                            "taskmesh.execution.batch-size",
                                            "10",

                                            "taskmesh.execution.poll-interval-ms",
                                            "100",

                                            "taskmesh.execution.initial-delay-ms",
                                            "0"
                                    )
                            )
                    );

            context.registerBean(
                    LocalExecutionProcessor.class,
                    () -> processor
            );

            context.register(
                    LocalExecutionPollingConfiguration.class
            );

            context.refresh();

            assertNotNull(
                    context.getBean(
                            LocalExecutionPoller.class
                    )
            );

            assertTrue(
                    invoked.await(
                            5,
                            TimeUnit.SECONDS
                    )
            );

            verify(processor, atLeastOnce())
                    .processNext(10);
        }
    }
}
