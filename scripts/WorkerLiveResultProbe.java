import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import com.taskmesh.common.execution.WorkerExecutionGrant;
import com.taskmesh.common.execution.handler.DefaultJobHandlers;

import com.taskmesh.worker.execution.WorkerExecutionEngine;
import com.taskmesh.worker.execution.WorkerExecutionCoordinator;
import com.taskmesh.worker.execution.WorkerPendingResults;
import com.taskmesh.worker.execution.WorkerResultReportingClient;

import java.net.URI;

import java.time.Instant;
import java.time.Duration;

import com.taskmesh.worker.execution.WorkerResultRetryProcessor;
import com.taskmesh.worker.execution.WorkerResultRetryRuntime;

import java.util.Map;
import java.util.UUID;

import java.util.concurrent.TimeUnit;

public class WorkerLiveResultProbe {

    public static void main(String[] args)
            throws Exception {

        require(
                args.length == 13
                        || (
                                args.length == 14
                                && "outage".equals(args[13])
                        ),
                "Invalid probe arguments"
        );

        boolean outage = args.length == 14;

        String secret = System.getenv(
                "TASKMESH_PROBE_SECRET"
        );

        var grant = new WorkerExecutionGrant(
                UUID.fromString(args[1]),
                UUID.fromString(args[2]),
                Long.parseLong(args[3]),
                Long.parseLong(args[4]),
                Integer.parseInt(args[5]),
                args[6],
                UUID.fromString(args[7]),
                Long.parseLong(args[8]),
                Long.parseLong(args[9]),
                JobType.SIMULATION,
                JobPriority.NORMAL,
                Map.of("durationMs", 100),
                Integer.parseInt(args[12]),
                Instant.parse(args[10]),
                Instant.parse(args[11])
        );

        var pending = new WorkerPendingResults(2);

        try (
                var client =
                        new WorkerResultReportingClient(
                                URI.create(args[0]),
                                grant.workerId(),
                                grant.workerInstanceId(),
                                secret
                        );

                var engine =
                        new WorkerExecutionEngine(
                                grant.workerId(),
                                grant.workerInstanceId(),
                                1,
                                DefaultJobHandlers.createRegistry()
                        )
        ) {

            var coordinator =
                    new WorkerExecutionCoordinator(
                            engine,
                            pending,
                            client
                    );

            var result = coordinator.execute(grant)
                    .orElseThrow();

            require(
                    result.successful(),
                    "Simulation handler failed"
            );

            require(
                    result.matchesGrant(grant),
                    "Execution identity mismatch"
            );

            require(
                    pending.snapshot().pending() == 1,
                    "Result was not retained"
            );

            long deadline = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(5);

            while (pending.readyReports().isEmpty()
                    && System.nanoTime() < deadline) {

                Thread.sleep(10);
            }

            require(
                    !pending.readyReports().isEmpty(),
                    "Physical handler termination not confirmed"
            );

            if (outage) {

                var processor =
                        new WorkerResultRetryProcessor(
                                pending,
                                client,
                                1
                        );

                require(
                        processor.runPass() == 1,
                        "Initial reporting pass missing"
                );

                var state = processor.retryStates()
                        .get(result.reportId());

                require(
                        state != null
                                && state.failures() == 1
                                && !state.quarantined()
                                && state.httpStatus() == 503,
                        "Temporary outage not classified correctly"
                );

                require(
                        pending.pendingReports().size() == 1
                                && pending.pendingReports()
                                        .getFirst() == result,
                        "Original result was not retained"
                );

                require(
                        coordinator.execute(grant).isEmpty(),
                        "Duplicate handler execution was admitted"
                );

                System.out.println(
                        "PASS: Original result retained during outage"
                );

                try (var runtime =
                             new WorkerResultRetryRuntime(
                                     processor,
                                     Duration.ofMillis(100)
                             )) {

                    runtime.start();

                    coordinator.stopAdmission();

                    var shutdown = engine.shutdown(
                            Duration.ofSeconds(2),
                            Duration.ofSeconds(2)
                    );

                    require(
                            shutdown.clean(),
                            "Handler shutdown incomplete"
                    );

                    long drainDeadline = System.nanoTime()
                            + TimeUnit.SECONDS.toNanos(20);

                    while (!pending.isDrained()
                            && System.nanoTime() < drainDeadline) {

                        Thread.sleep(20);
                    }

                    require(
                            pending.isDrained(),
                            "Result recovery did not complete"
                    );

                    require(
                            runtime.stop(Duration.ofSeconds(5)),
                            "Retry scheduler did not terminate"
                    );

                    require(
                            processor.retryStates().isEmpty(),
                            "Retry state was not cleared"
                    );

                    require(
                            processor.quarantinedCount() == 0,
                            "Recovered result was quarantined"
                    );

                    System.out.println(
                            "PASS: Automatic result retry recovered"
                    );

                    System.out.println(
                            "PASS: Handler and reporting shutdown drained"
                    );
                }

            } else {

                var acknowledged = coordinator.tryReport(
                        grant.attemptId()
                );

                require(
                        acknowledged ==
                                WorkerPendingResults
                                        .ReportAttempt
                                        .ACKNOWLEDGED,

                        "Backend acknowledgement missing"
                );
            }

            require(
                    pending.isDrained(),
                    "Pending result was not released"
            );

            // Simulate retransmission of the same
            // already acknowledged execution result.
            var duplicate = client.report(result);

            require(
                    duplicate ==
                            WorkerResultReportingClient
                                    .Disposition
                                    .DURABLE_DUPLICATE,

                    "Duplicate report not recognized"
            );

            require(
                    pending.snapshot().occupied() == 0,
                    "Pending storage was not drained"
            );

            System.out.println(
                    "PROBE_OK reportId="
                            + result.reportId()
            );
        }
    }

    private static void require(
            boolean condition,
            String message
    ) {

        if (!condition) {

            throw new IllegalStateException(message);
        }
    }
}
