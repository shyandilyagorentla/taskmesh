package com.taskmesh.backend.schedule;

import static com.taskmesh.backend.observability.RuntimeMetrics.Operation.*;
import static com.taskmesh.backend.observability.RuntimeMetrics.Outcome.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Instant;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ConditionalOnProperty(
        prefix = "taskmesh.scheduler",
        name = "enabled",
        havingValue = "true"
)
public class SchedulePollingConfiguration {

    @Bean
    public PollingTask taskmeshPollingTask(
            FixedDelayPollingService completionPolling,
            DueSchedulePollingService duePolling,

            @Value("${taskmesh.scheduler.batch-size:25}")
            int batchSize
    ) {

        return new PollingTask(
                completionPolling,
                duePolling,
                batchSize
        );
    }

    public static class PollingTask {

        private static final Logger log =
                LoggerFactory.getLogger(PollingTask.class);

        private final FixedDelayPollingService completionPolling;
        private final DueSchedulePollingService duePolling;
        private final int batchSize;

        private com.taskmesh.backend.observability.RuntimeMetrics runtimeMetrics =
                com.taskmesh.backend.observability.RuntimeMetrics.disabled();

        @org.springframework.beans.factory.annotation.Autowired(required = false)
        void configureRuntimeMetrics(com.taskmesh.backend.observability.RuntimeMetrics metrics) {
            this.runtimeMetrics = metrics;
        }

        public PollingTask(
                FixedDelayPollingService completionPolling,
                DueSchedulePollingService duePolling,
                int batchSize
        ) {

            if (batchSize < 1 || batchSize > 100) {

                throw new IllegalArgumentException(
                        "Scheduler batch size must be between 1 and 100"
                );
            }

            this.completionPolling = completionPolling;
            this.duePolling = duePolling;
            this.batchSize = batchSize;

            log.info(
                    "TaskMesh automatic scheduler enabled: batchSize={}",
                    batchSize
            );
        }

        @Scheduled(
                fixedDelayString =
                        "${taskmesh.scheduler.poll-interval-ms:1000}",
                initialDelayString =
                        "${taskmesh.scheduler.initial-delay-ms:3000}"
        )
        public void tick() {

            try {

                var completion = runtimeMetrics.observe(SCHEDULE_COMPLETION,
                        () -> completionPolling.poll(batchSize), value -> value.failed() > 0 ? DEGRADED : SUCCESS);
                runtimeMetrics.mutations(SCHEDULE_COMPLETION, (long) completion.continued() + completion.completed());

                if (completion.continued() > 0
                        || completion.completed() > 0
                        || completion.failed() > 0) {

                    log.info(
                            "Completion polling: discovered={}, continued={}, completed={}, failed={}",
                            completion.discovered(),
                            completion.continued(),
                            completion.completed(),
                            completion.failed()
                    );
                }

            } catch (RuntimeException exception) {

                log.error(
                        "Completion polling cycle failed: errorType={}",
                        exception.getClass().getSimpleName()
                );
            }

            try {

                var due = runtimeMetrics.observe(SCHEDULE_DUE,
                        () -> duePolling.poll(Instant.now(), batchSize), value -> value.failed() > 0 ? DEGRADED : SUCCESS);
                runtimeMetrics.mutations(SCHEDULE_DUE, due.created());

                if (due.created() > 0 || due.failed() > 0) {

                    log.info(
                            "Schedule polling: discovered={}, created={}, skipped={}, duplicates={}, failed={}",
                            due.discovered(),
                            due.created(),
                            due.skipped(),
                            due.duplicates(),
                            due.failed()
                    );
                }

            } catch (RuntimeException exception) {

                log.error(
                        "Due schedule polling cycle failed: errorType={}",
                        exception.getClass().getSimpleName()
                );
            }
        }
    }
}
