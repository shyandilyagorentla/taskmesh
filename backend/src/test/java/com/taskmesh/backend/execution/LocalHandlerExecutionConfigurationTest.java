package com.taskmesh.backend.execution;

import org.junit.jupiter.api.Test;

import org.springframework.context.annotation
        .AnnotationConfigApplicationContext;

import org.springframework.core.env.MapPropertySource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class LocalHandlerExecutionConfigurationTest {

    @Test
    void shouldRegisterExecutorWithDefaultConcurrency() {

        try (var applicationContext =
                new AnnotationConfigApplicationContext(
                        JobHandlerConfiguration.class,
                        LocalHandlerExecutionConfiguration.class
                )) {

            var executor = applicationContext.getBean(
                    LocalHandlerExecutor.class
            );

            assertEquals(
                    2,
                    executor.maxConcurrentHandlers()
            );

            assertSame(
                    executor,
                    applicationContext.getBean(
                            LocalHandlerExecutor.class
                    )
            );
        }
    }

    @Test
    void shouldApplyConfiguredConcurrencyLimit() {

        try (var applicationContext =
                new AnnotationConfigApplicationContext()) {

            applicationContext.getEnvironment()
                    .getPropertySources()
                    .addFirst(
                            new MapPropertySource(
                                    "execution-test",
                                    Map.of(
                                            "taskmesh.execution.max-concurrent-handlers",
                                            "4"
                                    )
                            )
                    );

            applicationContext.register(
                    JobHandlerConfiguration.class,
                    LocalHandlerExecutionConfiguration.class
            );

            applicationContext.refresh();

            var executor = applicationContext.getBean(
                    LocalHandlerExecutor.class
            );

            assertEquals(
                    4,
                    executor.maxConcurrentHandlers()
            );
        }
    }
}
