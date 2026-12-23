package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.*;
import com.taskmesh.common.execution.handler.DefaultJobHandlers;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class HandlerCapacityReservationTest {

    @Test
    void shouldReserveAndReleaseBoundedCapacity() {

        try (var executor = new LocalHandlerExecutor(
                DefaultJobHandlers.createRegistry(),
                2
        )) {

            var first =
                    executor.tryReserve().orElseThrow();

            var second =
                    executor.tryReserve().orElseThrow();

            assertTrue(
                    executor.tryReserve().isEmpty()
            );

            first.close();
            first.close();

            try (var replacement =
                    executor.tryReserve().orElseThrow()) {

                assertTrue(
                        executor.tryReserve().isEmpty()
                );
            }

            second.close();

            try (
                    var a = executor.tryReserve().orElseThrow();
                    var b = executor.tryReserve().orElseThrow()
            ) {

                assertTrue(
                        executor.tryReserve().isEmpty()
                );
            }
        }
    }

    @Test
    void shouldRetainCapacityUntilTimedOutHandlerActuallyExits()
            throws Exception {

        AtomicLong clock = new AtomicLong();

        CountDownLatch entered =
                new CountDownLatch(1);

        CountDownLatch release =
                new CountDownLatch(1);

        JobHandler handler = new JobHandler() {

            @Override
            public JobType type() {

                return JobType.SIMULATION;
            }

            @Override
            public JobHandlerResult execute(
                    JobExecutionContext context
            ) {

                entered.countDown();

                long deadline = System.nanoTime()
                        + TimeUnit.SECONDS.toNanos(10);

                // Deliberately ignore interruption
                // to test capacity accounting.
                while (release.getCount() > 0
                        && System.nanoTime() - deadline < 0) {

                    try {

                        release.await(
                                100,
                                TimeUnit.MILLISECONDS
                        );

                    } catch (InterruptedException ignored) {
                    }
                }

                return JobHandlerResult.success(
                        Map.of("processed", true)
                );
            }
        };

        ExecutionControl control =
                new ExecutionControl(
                        Duration.ofSeconds(1),
                        clock::get
                );

        var context = new JobExecutionContext(
                UUID.randomUUID(),
                1L,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                Map.of(),
                1,
                Instant.now(),
                control
        );

        try (
                var executor = new LocalHandlerExecutor(
                        new JobHandlerRegistry(List.of(handler)),
                        1
                );

                var caller =
                        Executors.newSingleThreadExecutor()
        ) {

            try {

                var future = caller.submit(
                        () -> executor.run(context)
                );

                assertTrue(
                        entered.await(5, TimeUnit.SECONDS)
                );

                clock.set(
                        TimeUnit.SECONDS.toNanos(1)
                );

                var outcome = future.get(
                        5,
                        TimeUnit.SECONDS
                );

                assertEquals(
                        ExecutionStatus.TIMED_OUT,
                        outcome.status()
                );

                assertTrue(
                        executor.tryReserve().isEmpty()
                );

            } finally {

                release.countDown();
            }

            long deadline = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(5);

            LocalHandlerExecutor.Reservation available =
                    null;

            while (available == null
                    && System.nanoTime() - deadline < 0) {

                available = executor.tryReserve()
                        .orElse(null);

                if (available == null) {

                    Thread.sleep(10);
                }
            }

            assertNotNull(available);

            available.close();
        }
    }
}
