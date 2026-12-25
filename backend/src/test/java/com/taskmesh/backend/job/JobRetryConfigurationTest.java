package com.taskmesh.backend.job;

import com.taskmesh.backend.entity.Job;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.RetryStrategy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class JobRetryConfigurationTest {

    private static JobDtos.JobConfigRequest request(
            RetryStrategy strategy,
            Integer maximumDelay,
            Integer jitter
    ) {

        return new JobDtos.JobConfigRequest(
                "Retry test",
                "Policy configuration test",
                JobType.SIMULATION,
                JobPriority.NORMAL,
                Map.of("durationMs", 500),
                30,
                3,
                10,
                strategy,
                maximumDelay,
                jitter
        );
    }

    @Test
    void shouldPreserveLegacyCreationDefaults() {

        Job job = new Job();

        var configuration =
                JobService.resolveRetryConfiguration(
                        job,
                        request(null, null, null)
                );

        assertEquals(
                RetryStrategy.FIXED,
                configuration.strategy()
        );

        assertEquals(3600, configuration.maxDelaySeconds());

        assertEquals(0, configuration.jitterPercent());

        assertEquals(10, configuration.initialDelaySeconds());

        assertEquals(3, configuration.maxRetries());
    }

    @Test
    void shouldAcceptExplicitExponentialConfiguration() {

        var configuration =
                JobService.resolveRetryConfiguration(
                        new Job(),
                        request(
                                RetryStrategy.EXPONENTIAL,
                                120,
                                25
                        )
                );

        assertEquals(
                RetryStrategy.EXPONENTIAL,
                configuration.strategy()
        );

        assertEquals(120, configuration.maxDelaySeconds());

        assertEquals(25, configuration.jitterPercent());
    }

    @Test
    void shouldPreserveOmittedFieldsOnUpdate() {

        Job job = new Job();

        job.setRetryStrategy(RetryStrategy.EXPONENTIAL);
        job.setRetryMaxDelaySeconds(120);
        job.setRetryJitterPercent(25);

        var configuration =
                JobService.resolveRetryConfiguration(
                        job,
                        request(null, null, null)
                );

        assertEquals(
                RetryStrategy.EXPONENTIAL,
                configuration.strategy()
        );

        assertEquals(120, configuration.maxDelaySeconds());

        assertEquals(25, configuration.jitterPercent());
    }

    @Test
    void shouldSupportPartialPolicyUpdate() {

        Job job = new Job();

        job.setRetryStrategy(RetryStrategy.EXPONENTIAL);
        job.setRetryMaxDelaySeconds(120);
        job.setRetryJitterPercent(25);

        var configuration =
                JobService.resolveRetryConfiguration(
                        job,
                        request(null, 300, null)
                );

        assertEquals(
                RetryStrategy.EXPONENTIAL,
                configuration.strategy()
        );

        assertEquals(300, configuration.maxDelaySeconds());

        assertEquals(25, configuration.jitterPercent());
    }

    @Test
    void shouldAllowExplicitReturnToFixedStrategy() {

        Job job = new Job();

        job.setRetryStrategy(RetryStrategy.EXPONENTIAL);
        job.setRetryMaxDelaySeconds(120);
        job.setRetryJitterPercent(25);

        var configuration =
                JobService.resolveRetryConfiguration(
                        job,
                        request(
                                RetryStrategy.FIXED,
                                null,
                                0
                        )
                );

        assertEquals(
                RetryStrategy.FIXED,
                configuration.strategy()
        );

        assertEquals(0, configuration.jitterPercent());
    }

    @ParameterizedTest
    @CsvSource({
        "FIXED, 60, 25",
        "EXPONENTIAL, 5, 0",
        "EXPONENTIAL, 3601, 0",
        "EXPONENTIAL, 60, -1",
        "EXPONENTIAL, 60, 51"
    })
    void shouldRejectInvalidPolicy(
            RetryStrategy strategy,
            int maximumDelay,
            int jitter
    ) {

        assertThrows(
                JobApiException.class,
                () -> JobService.resolveRetryConfiguration(
                        new Job(),
                        request(
                                strategy,
                                maximumDelay,
                                jitter
                        )
                )
        );
    }

    @Test
    void shouldRetainLegacyJavaConstructor() {

        var request = new JobDtos.JobConfigRequest(
                "Legacy job",
                null,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                Map.of("durationMs", 500),
                30,
                3,
                10
        );

        assertNull(request.retryStrategy());

        assertNull(request.retryMaxDelaySeconds());

        assertNull(request.retryJitterPercent());
    }
}
