package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.execution.JobHandlerException;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class JobExecutionContextFactoryTest {

    private ExecutionLifecycleService.ClaimedExecution claim(
            Map<String, Object> payload
    ) {

        return new ExecutionLifecycleService.ClaimedExecution(
                1L,
                UUID.randomUUID(),
                10L,
                JobType.SIMULATION,
                JobPriority.HIGH,
                payload,
                120,
                1,
                2,
                15,
                Instant.parse("2030-01-01T10:00:00Z"),
                2L
        );
    }

    @Test
    void shouldConvertClaimIntoHandlerContext() {

        var claim = claim(
                Map.of("durationMs", 500)
        );

        var context =
                JobExecutionContextFactory.fromClaim(claim);

        assertEquals(
                claim.executionId(),
                context.executionId()
        );

        assertEquals(
                claim.jobId().longValue(),
                context.jobId()
        );

        assertEquals(
                claim.jobType(),
                context.jobType()
        );

        assertEquals(
                claim.priority(),
                context.priority()
        );

        assertEquals(
                claim.startedAt(),
                context.startedAt()
        );

        assertEquals(
                claim.attemptNumber(),
                context.attemptNumber()
        );

        assertEquals(
                claim.payload(),
                context.payload()
        );

        assertDoesNotThrow(context::checkpoint);

        context.control().cancel();

        var error = assertThrows(
                JobHandlerException.class,
                context::checkpoint
        );

        assertEquals(
                JobHandlerException.Code.CANCELLED,
                error.getCode()
        );
    }

    @Test
    void shouldIsolateNestedClaimPayload() {

        List<Object> values =
                new ArrayList<>(List.of(10, 20));

        var claim = claim(
                Map.of("values", values)
        );

        var context =
                JobExecutionContextFactory.fromClaim(claim);

        values.add(30);

        assertEquals(
                List.of(10, 20),
                context.payload().get("values")
        );
    }
}
