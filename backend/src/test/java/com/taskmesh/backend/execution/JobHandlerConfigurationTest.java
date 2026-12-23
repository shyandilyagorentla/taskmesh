package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.execution.JobHandlerRegistry;

import org.junit.jupiter.api.Test;

import org.springframework.context.annotation
        .AnnotationConfigApplicationContext;

import java.math.BigDecimal;
import java.time.Instant;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class JobHandlerConfigurationTest {

    @Test
    void shouldExposeCompleteRegistryAsSingletonBean() {

        try (var applicationContext =
                new AnnotationConfigApplicationContext(
                        JobHandlerConfiguration.class
                )) {

            JobHandlerRegistry registry =
                    applicationContext.getBean(
                            JobHandlerRegistry.class
                    );

            assertEquals(6, registry.size());

            assertEquals(
                    EnumSet.allOf(JobType.class),
                    registry.supportedTypes()
            );

            assertSame(
                    registry,
                    applicationContext.getBean(
                            JobHandlerRegistry.class
                    )
            );

            assertDoesNotThrow(registry::requireComplete);
        }
    }

    @Test
    void shouldExecuteClaimedWorkloadThroughRegisteredHandler() {

        try (var applicationContext =
                new AnnotationConfigApplicationContext(
                        JobHandlerConfiguration.class
                )) {

            var claim =
                    new ExecutionLifecycleService.ClaimedExecution(
                            1L,
                            UUID.randomUUID(),
                            10L,
                            JobType.DATA_PROCESSING,
                            JobPriority.HIGH,
                            Map.of(
                                    "operation", "SUM",
                                    "values", List.of(10, 20, 30)
                            ),
                            120,
                            1,
                            2,
                            15,
                            Instant.now(),
                            2L
                    );

            var context =
                    JobExecutionContextFactory.fromClaim(
                            claim
                    );

            JobHandlerRegistry registry =
                    applicationContext.getBean(
                            JobHandlerRegistry.class
                    );

            var result = registry
                    .resolve(claim.jobType())
                    .execute(context);

            assertEquals(
                    "DATA_PROCESSING",
                    result.output().get("handler")
            );

            assertEquals(
                    0,
                    new BigDecimal("60")
                            .compareTo(
                                    (BigDecimal) result
                                            .output()
                                            .get("result")
                            )
            );
        }
    }
}
