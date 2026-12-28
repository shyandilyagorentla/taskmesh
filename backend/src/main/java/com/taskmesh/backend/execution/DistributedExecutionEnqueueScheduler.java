package com.taskmesh.backend.execution;

import static com.taskmesh.backend.observability.RuntimeMetrics.Operation.*;
import static com.taskmesh.backend.observability.RuntimeMetrics.Outcome.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.OffsetDateTime;
import java.util.Objects;

@Component
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed.runtime",
        name = {
                "enabled",
                "scheduling.enabled"
        },
        havingValue = "true"
)
public final class DistributedExecutionEnqueueScheduler {

    private static final Logger log =
            LoggerFactory.getLogger(
                    DistributedExecutionEnqueueScheduler.class
            );

    private final ExecutionQueueService queueService;

    private final JdbcTemplate jdbc;

    private final int batchSize;

    private com.taskmesh.backend.observability.RuntimeMetrics runtimeMetrics =
            com.taskmesh.backend.observability.RuntimeMetrics.disabled();

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    void configureRuntimeMetrics(com.taskmesh.backend.observability.RuntimeMetrics metrics) {
        this.runtimeMetrics = metrics;
    }

    public DistributedExecutionEnqueueScheduler(

            ExecutionQueueService queueService,

            JdbcTemplate jdbc,

            @Value("${taskmesh.execution.distributed.runtime.batch-size:25}")
            int batchSize

    ) {

        this.queueService =
                Objects.requireNonNull(queueService);

        this.jdbc =
                Objects.requireNonNull(jdbc);

        if (batchSize < 1 || batchSize > 100) {

            throw new IllegalArgumentException(
                    "Invalid distributed enqueue batch size"
            );
        }

        this.batchSize = batchSize;
    }

    @Scheduled(

            fixedDelayString =
                    "${taskmesh.execution.distributed.runtime.fixed-delay-ms:1000}",

            initialDelayString =
                    "${taskmesh.execution.distributed.runtime.initial-delay-ms:3000}"
    )
    public void tick() {

        var result = runOnce();

        if (result.failed() > 0) {

            log.warn(

                    "Distributed enqueue degraded: "
                            + "discovered={}, enqueued={}, skipped={}, failed={}",

                    result.discovered(),

                    result.enqueued(),

                    result.skipped(),

                    result.failed()
            );

        } else if (result.enqueued() > 0) {

            log.info(

                    "Distributed enqueue completed: "
                            + "discovered={}, enqueued={}, skipped={}",

                    result.discovered(),

                    result.enqueued(),

                    result.skipped()
            );
        }
    }

    public ExecutionQueueService.QueueResult runOnce() {
        var result = runtimeMetrics.observe(DISTRIBUTED_ENQUEUE, this::runEnqueue,
                value -> value.failed() > 0 ? DEGRADED : SUCCESS);
        runtimeMetrics.mutations(DISTRIBUTED_ENQUEUE, result.enqueued());
        return result;
    }

    private ExecutionQueueService.QueueResult runEnqueue() {

        if (TransactionSynchronizationManager
                .isActualTransactionActive()) {

            throw new IllegalStateException(
                    "Distributed enqueue must not run "
                            + "inside an enclosing transaction"
            );
        }

        OffsetDateTime databaseTime =
                Objects.requireNonNull(

                        jdbc.queryForObject(
                                "SELECT clock_timestamp()",
                                OffsetDateTime.class
                        )
                );

        return queueService.enqueueDue(
                databaseTime.toInstant(),
                batchSize
        );
    }
}
