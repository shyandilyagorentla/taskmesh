package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.backend.schedule.*;
import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import org.springframework.http.MediaType;

import java.util.List;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
class SchedulerConcurrencyIntegrationTest
        extends SchedulerRegressionSupport {

    private <T> List<T> race(Callable<T> operation)
            throws Exception {

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        Callable<T> concurrentOperation = () -> {

            ready.countDown();

            assertTrue(
                    start.await(10, TimeUnit.SECONDS)
            );

            return operation.call();
        };

        try {

            Future<T> first =
                    executor.submit(concurrentOperation);

            Future<T> second =
                    executor.submit(concurrentOperation);

            assertTrue(
                    ready.await(10, TimeUnit.SECONDS)
            );

            start.countDown();

            return List.of(
                    first.get(30, TimeUnit.SECONDS),
                    second.get(30, TimeUnit.SECONDS)
            );

        } finally {

            start.countDown();
            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            30, TimeUnit.SECONDS
                    )
            );
        }
    }

    @Test
    void shouldGenerateOnlyOneOccurrenceAcrossConcurrentRequests()
            throws Exception {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.ONE_TIME
        );

        var results = race(
                () -> generate(schedule)
        );

        assertEquals(
                1L,
                results.stream()
                        .filter(result ->
                                result ==
                                ScheduledExecutionGenerator.Result.CREATED)
                        .count()
        );

        assertEquals(
                1L,
                results.stream()
                        .filter(result ->
                                result ==
                                ScheduledExecutionGenerator.Result.SKIPPED)
                        .count()
        );

        assertEquals(
                1L,
                executionRepository.countByJobId(job.getId())
        );

        var persisted = reloadSchedule(schedule.getId());

        assertEquals(1L, persisted.getTotalRuns());

        assertEquals(
                ScheduleStatus.COMPLETED,
                persisted.getStatus()
        );

        assertNull(persisted.getNextRunAt());

        Long audits = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_type = 'SYSTEM'
                  AND action = 'EXECUTION_CREATED'
                  AND metadata ->> 'scheduleId' = ?
                """,
                Long.class,
                schedule.getId().toString()
        );

        assertEquals(1L, audits);
    }

    @Test
    void shouldReconcileFixedDelayOnlyOnceUnderConcurrency()
            throws Exception {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.FIXED_DELAY
        );

        assertEquals(
                ScheduledExecutionGenerator.Result.CREATED,
                generate(schedule)
        );

        finishExecution(
                schedule,
                START.plusSeconds(30)
        );

        long version = reloadSchedule(
                schedule.getId()
        ).getVersion();

        var results = race(
                () -> completionService.reconcile(
                        job.getId(),
                        schedule.getId()
                )
        );

        assertEquals(
                1L,
                results.stream()
                        .filter(result ->
                                result ==
                                FixedDelayCompletionService.Result
                                        .NEXT_RUN_SCHEDULED)
                        .count()
        );

        assertEquals(
                1L,
                results.stream()
                        .filter(result ->
                                result ==
                                FixedDelayCompletionService.Result.SKIPPED)
                        .count()
        );

        var persisted = reloadSchedule(schedule.getId());

        assertEquals(
                START.plusSeconds(90),
                persisted.getNextRunAt()
        );

        assertEquals(version + 1, persisted.getVersion());
        assertEquals(1L, persisted.getTotalRuns());

        Long audits = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_type = 'SYSTEM'
                  AND action = 'SCHEDULE_CONTINUED'
                  AND resource_type = 'SCHEDULE'
                  AND resource_id = ?
                """,
                Long.class,
                schedule.getId().toString()
        );

        assertEquals(1L, audits);
    }

    @Test
    void shouldPollOnlyCompletedExecutionsWithinBatchLimit() {

        var job = createStoredJob(JobStatus.ACTIVE);

        var waiting = createSchedule(
                job, ScheduleType.FIXED_DELAY
        );

        var first = createSchedule(
                job, ScheduleType.FIXED_DELAY
        );

        var second = createSchedule(
                job, ScheduleType.FIXED_DELAY
        );

        for (var schedule : List.of(waiting, first, second)) {

            assertEquals(
                    ScheduledExecutionGenerator.Result.CREATED,
                    generate(schedule)
            );
        }

        finishExecution(first, START.plusSeconds(10));
        finishExecution(second, START.plusSeconds(20));

        var result = completionPolling.poll(1);

        assertEquals(1, result.discovered());
        assertEquals(1, result.continued());
        assertEquals(0, result.failed());

        assertEquals(
                START.plusSeconds(70),
                reloadSchedule(first.getId()).getNextRunAt()
        );

        assertNull(
                reloadSchedule(second.getId()).getNextRunAt()
        );

        result = completionPolling.poll(1);

        assertEquals(1, result.continued());

        assertEquals(
                START.plusSeconds(80),
                reloadSchedule(second.getId()).getNextRunAt()
        );

        assertNull(
                reloadSchedule(waiting.getId()).getNextRunAt()
        );

        assertEquals(
                0,
                completionPolling.poll(10).discovered()
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> completionPolling.poll(0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> completionPolling.poll(101)
        );
    }

    @Test
    void shouldResumeWaitingFixedDelayScheduleThroughApi()
            throws Exception {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.FIXED_DELAY
        );

        assertEquals(
                ScheduledExecutionGenerator.Result.CREATED,
                generate(schedule)
        );

        long version = reloadSchedule(
                schedule.getId()
        ).getVersion();

        mockMvc.perform(
                post("/api/schedules/{id}/pause", schedule.getId())
                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(
                                """
                                {"expectedVersion": %d}
                                """.formatted(version)
                        )
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PAUSED"));

        mockMvc.perform(
                post("/api/schedules/{id}/resume", schedule.getId())
                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(
                                """
                                {"expectedVersion": %d}
                                """.formatted(version + 1)
                        )
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.nextRunAt").isEmpty())
                .andExpect(jsonPath("$.totalRuns").value(1));

        assertEquals(
                0,
                duePolling.poll(
                        START.plusSeconds(3600), 10
                ).created()
        );

        assertEquals(
                1L,
                executionRepository.countByJobId(job.getId())
        );

        finishExecution(
                schedule,
                START.plusSeconds(30)
        );

        assertEquals(
                1,
                completionPolling.poll(10).continued()
        );

        assertEquals(
                START.plusSeconds(90),
                reloadSchedule(schedule.getId()).getNextRunAt()
        );
    }

    @Test
    void shouldDisableAutomaticSchedulerInTestProfile() {

        assertTrue(
                applicationContext
                        .getBeansOfType(
                                SchedulePollingConfiguration.class
                        )
                        .isEmpty()
        );

        assertTrue(
                applicationContext
                        .getBeansOfType(
                                SchedulePollingConfiguration.PollingTask.class
                        )
                        .isEmpty()
        );
    }
}
