package com.taskmesh.common.execution.handler;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class DefaultJobHandlersTest {

    @Test
    void shouldRegisterEverySupportedJobType() {

        JobHandlerRegistry registry =
                DefaultJobHandlers.createRegistry();

        assertEquals(6, registry.size());

        assertEquals(
                EnumSet.allOf(JobType.class),
                registry.supportedTypes()
        );

        assertDoesNotThrow(registry::requireComplete);

        for (JobType type : JobType.values()) {

            assertEquals(
                    type,
                    registry.resolve(type).type()
            );
        }
    }

    @Test
    void shouldExecuteEveryHandlerThroughRegistry() {

        JobHandlerRegistry registry =
                DefaultJobHandlers.createRegistry();

        Map<JobType, Map<String, Object>> payloads =
                Map.of(
                        JobType.SIMULATION,
                        Map.of("durationMs", 0),

                        JobType.DATA_PROCESSING,
                        Map.of(
                                "operation", "SUM",
                                "values", List.of(1, 2, 3)
                        ),

                        JobType.REPORT_GENERATION,
                        Map.of(
                                "values", List.of(10, 20, 30)
                        ),

                        JobType.CHECKSUM,
                        Map.of("input", "TaskMesh"),

                        JobType.BATCH_PROCESSING,
                        Map.of(
                                "operation", "UPPERCASE",
                                "items", List.of("TaskMesh")
                        ),

                        JobType.HEALTH_CHECK,
                        Map.of("check", "ALL")
                );

        for (JobType type : JobType.values()) {

            JobExecutionContext context =
                    new JobExecutionContext(
                            UUID.randomUUID(),
                            1L,
                            type,
                            JobPriority.NORMAL,
                            payloads.get(type),
                            1,
                            Instant.now(),
                            new ExecutionControl(
                                    Duration.ofSeconds(30)
                            )
                    );

            JobHandlerResult result = registry
                    .resolve(type)
                    .execute(context);

            assertEquals(
                    type.name(),
                    result.output().get("handler")
            );

            assertFalse(result.output().isEmpty());
        }
    }
}
