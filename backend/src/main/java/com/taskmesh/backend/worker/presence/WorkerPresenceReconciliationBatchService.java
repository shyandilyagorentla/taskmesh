package com.taskmesh.backend.worker.presence;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;

@Service
@ConditionalOnProperty(
        prefix = "taskmesh.worker.presence",
        name = "enabled",
        havingValue = "true"
)
public class WorkerPresenceReconciliationBatchService {

    private static final Logger log =
            LoggerFactory.getLogger(
                    WorkerPresenceReconciliationBatchService.class
            );

    public static final int MAX_BATCH_SIZE = 100;

    static final String DISCOVER_WORKERS_SQL = """
            SELECT id, worker_id
            FROM workers
            WHERE id > ?
              AND status IN (
                    'ONLINE',
                    'BUSY',
                    'DRAINING'
                )
            ORDER BY id ASC
            LIMIT ?
            """;

    record WorkerReference(
            long id,
            String workerId
    ) {}

    public record BatchResult(
            int discovered,
            int reconciled,
            int disappeared,
            int failed,
            Map<
                    WorkerPresenceReconciliationPolicy.Outcome,
                    Integer
            > outcomes,
            long nextCursor,
            boolean sweepCompleted
    ) {

        public BatchResult {

            outcomes = Map.copyOf(outcomes);
        }

        public int count(
                WorkerPresenceReconciliationPolicy.Outcome outcome
        ) {

            return outcomes.getOrDefault(
                    outcome,
                    0
            );
        }
    }

    private final JdbcTemplate jdbc;

    private final WorkerPresenceReconciliationService reconciliation;

    private long cursor = 0L;

    public WorkerPresenceReconciliationBatchService(
            JdbcTemplate jdbc,
            WorkerPresenceReconciliationService reconciliation
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.reconciliation = Objects.requireNonNull(
                reconciliation
        );
    }

    public synchronized BatchResult runBatch(
            int batchSize
    ) {

        if (batchSize < 1
                || batchSize > MAX_BATCH_SIZE) {

            throw new IllegalArgumentException(
                    "Batch size must be between 1 and 100"
            );
        }

        var workers = jdbc.query(
                DISCOVER_WORKERS_SQL,

                (rs, number) -> new WorkerReference(
                        rs.getLong("id"),
                        rs.getString("worker_id")
                ),

                cursor,
                batchSize
        );

        var outcomes = new EnumMap<
                WorkerPresenceReconciliationPolicy.Outcome,
                Integer
        >(
                WorkerPresenceReconciliationPolicy
                        .Outcome.class
        );

        int reconciled = 0;
        int disappeared = 0;
        int failed = 0;

        for (var worker : workers) {

            try {

                var result = reconciliation.reconcile(
                        worker.workerId()
                );

                if (result.isEmpty()) {

                    disappeared++;

                } else {

                    var report = result.orElseThrow();

                    outcomes.merge(
                            report.outcome(),
                            1,
                            Integer::sum
                    );

                    reconciled++;
                }

            } catch (RuntimeException exception) {

                failed++;

                log.error(
                        "Worker reconciliation failed: "
                                + "workerId={}, errorType={}",

                        worker.workerId(),

                        exception.getClass()
                                .getSimpleName()
                );
            }

            // Advance even when one worker fails.
            // That worker will be retried in a later sweep.
            cursor = worker.id();
        }

        boolean sweepCompleted =
                workers.size() < batchSize;

        if (sweepCompleted) {

            cursor = 0L;
        }

        return new BatchResult(
                workers.size(),
                reconciled,
                disappeared,
                failed,
                outcomes,
                cursor,
                sweepCompleted
        );
    }
}
