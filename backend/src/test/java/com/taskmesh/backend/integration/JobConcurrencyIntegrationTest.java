package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.Job;
import com.taskmesh.common.domain.JobStatus;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
class JobConcurrencyIntegrationTest
        extends JobRegressionSupport {

    @Test
    void shouldAllowOnlyOneConcurrentUpdateForSameVersion()
            throws Exception {

        Job job = createStoredJob(JobStatus.DRAFT);

        Long jobId = job.getId();

        long version = job.getVersion();

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);

        var executor = Executors.newFixedThreadPool(2);

        try {

            var first = executor.submit(() -> {

                ready.countDown();

                assertTrue(
                        start.await(10, TimeUnit.SECONDS)
                );

                return update(
                        jobId,
                        version,
                        "Concurrent Update A"
                ).andReturn().getResponse().getStatus();
            });

            var second = executor.submit(() -> {

                ready.countDown();

                assertTrue(
                        start.await(10, TimeUnit.SECONDS)
                );

                return update(
                        jobId,
                        version,
                        "Concurrent Update B"
                ).andReturn().getResponse().getStatus();
            });

            assertTrue(
                    ready.await(10, TimeUnit.SECONDS)
            );

            start.countDown();

            List<Integer> statuses = List.of(
                    first.get(30, TimeUnit.SECONDS),
                    second.get(30, TimeUnit.SECONDS)
            );

            assertEquals(
                    List.of(200, 409),
                    statuses.stream().sorted().toList()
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

        Job persisted = jobRepository
                .findById(jobId)
                .orElseThrow();

        assertEquals(
                version + 1,
                persisted.getVersion()
        );

        assertTrue(
                List.of(
                        "Concurrent Update A",
                        "Concurrent Update B"
                ).contains(persisted.getName())
        );

        assertEquals(1L, countAudits(jobId));
    }

    @Test
    void shouldRejectArchivedJobConfigurationUpdate()
            throws Exception {

        Job job = createStoredJob(JobStatus.ARCHIVED);

        update(
                job.getId(),
                job.getVersion(),
                "Forbidden Update"
        )
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_JOB_TRANSITION"));

        Job persisted = jobRepository
                .findById(job.getId())
                .orElseThrow();

        assertEquals(
                "Regression Job",
                persisted.getName()
        );

        assertEquals(
                JobStatus.ARCHIVED,
                persisted.getStatus()
        );

        assertEquals(0L, countAudits(job.getId()));
    }

    @Test
    void shouldNotIncrementVersionForIdenticalUpdate()
            throws Exception {

        Job job = createStoredJob(JobStatus.DRAFT);

        long version = job.getVersion();

        update(
                job.getId(),
                version,
                "Regression Job"
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.version")
                        .value(version));

        Job persisted = jobRepository
                .findById(job.getId())
                .orElseThrow();

        assertEquals(
                version,
                persisted.getVersion()
        );

        assertEquals(0L, countAudits(job.getId()));
    }
}
