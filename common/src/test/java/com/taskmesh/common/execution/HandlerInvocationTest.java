package com.taskmesh.common.execution;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

class HandlerInvocationTest {

    private JobExecutionContext context() {

        return new JobExecutionContext(
                UUID.randomUUID(),
                15L,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                Map.of("durationMs", 500),
                1,
                Instant.now(),
                new ExecutionControl(
                        Duration.ofSeconds(30)
                )
        );
    }

    private JobHandlerRegistry registry(
            Function<JobExecutionContext,
                    JobHandlerResult> operation
    ) {

        JobHandler handler = new JobHandler() {

            @Override
            public JobType type() {

                return JobType.SIMULATION;
            }

            @Override
            public JobHandlerResult execute(
                    JobExecutionContext context
            ) {

                return operation.apply(context);
            }
        };

        return new JobHandlerRegistry(
                List.of(handler)
        );
    }

    @Test
    void shouldInvokeHandlerWithOriginalExecutionContext()
            throws Exception {

        var context = context();

        AtomicInteger calls =
                new AtomicInteger();

        var expected = JobHandlerResult.success(
                Map.of("processed", 10)
        );

        var registry = registry(received -> {

            assertSame(context, received);

            calls.incrementAndGet();

            return expected;
        });

        var result = HandlerInvocation.execute(
                registry,
                context
        );

        assertSame(expected, result);

        assertEquals(1, calls.get());
    }

    @Test
    void shouldRejectUnregisteredJobHandler() {

        var registry = new JobHandlerRegistry(
                List.of()
        );

        var failure = assertThrows(
                JobHandlerException.class,
                () -> HandlerInvocation.execute(
                        registry,
                        context()
                )
        );

        assertEquals(
                JobHandlerException.Code.HANDLER_NOT_FOUND,
                failure.getCode()
        );
    }

    @Test
    void shouldPreventInvocationAfterCancellation() {

        var context = context();

        context.control().cancel();

        AtomicInteger calls =
                new AtomicInteger();

        var registry = registry(received -> {

            calls.incrementAndGet();

            return JobHandlerResult.success(
                    Map.of()
            );
        });

        var failure = assertThrows(
                JobHandlerException.class,
                () -> HandlerInvocation.execute(
                        registry,
                        context
                )
        );

        assertEquals(
                JobHandlerException.Code.CANCELLED,
                failure.getCode()
        );

        assertEquals(0, calls.get());
    }

    @Test
    void shouldRejectSuccessfulReturnAfterCancellation() {

        var context = context();

        var registry = registry(received -> {

            received.control().cancel();

            return JobHandlerResult.success(
                    Map.of("completed", true)
            );
        });

        var failure = assertThrows(
                JobHandlerException.class,
                () -> HandlerInvocation.execute(
                        registry,
                        context
                )
        );

        assertEquals(
                JobHandlerException.Code.CANCELLED,
                failure.getCode()
        );
    }

    @Test
    void shouldRejectNullHandlerResult() {

        var registry = registry(received -> null);

        assertThrows(
                NullPointerException.class,
                () -> HandlerInvocation.execute(
                        registry,
                        context()
                )
        );
    }
}
