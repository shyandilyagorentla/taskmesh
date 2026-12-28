package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.ExecutionControl;

import jakarta.annotation.PreDestroy;

import javax.sql.DataSource;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.ZoneOffset;
import java.util.Objects;

import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

@Component
public final class LocalCancellationMonitor
        implements AutoCloseable {

    private static final Logger log =
            LoggerFactory.getLogger(
                    LocalCancellationMonitor.class
            );

    static final String SQL = """
            SELECT EXISTS (
                SELECT 1

                FROM job_executions

                WHERE id = ?

                  AND execution_id = ?

                  AND job_id = ?

                  AND attempt_count = ?

                  AND started_at = ?

                  AND version = ?

                  AND execution_engine = 'LOCAL'

                  AND status = 'CANCEL_REQUESTED'

                  AND cancellation_requested_at IS NOT NULL

                  AND completed_at IS NULL
            )
            """;

    @FunctionalInterface
    public interface Registration
            extends AutoCloseable {

        @Override
        void close();
    }

    private final JdbcTemplate jdbc;

    private final ScheduledThreadPoolExecutor scheduler;

    @Autowired
    public LocalCancellationMonitor(
            DataSource dataSource
    ) {

        this(new JdbcTemplate(dataSource));

        jdbc.setQueryTimeout(2);
    }

    LocalCancellationMonitor(
            JdbcTemplate jdbc
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.scheduler =
                new ScheduledThreadPoolExecutor(
                        1,
                        Thread.ofPlatform()
                                .daemon()
                                .name(
                                    "taskmesh-local-cancellation"
                                )
                                .factory()
                );

        scheduler.setRemoveOnCancelPolicy(true);

        scheduler
                .setExecuteExistingDelayedTasksAfterShutdownPolicy(
                        false
                );

        scheduler
                .setContinueExistingPeriodicTasksAfterShutdownPolicy(
                        false
                );
    }

    public Registration track(
            ExecutionLifecycleService.ClaimedExecution claim,
            ExecutionControl control
    ) {

        Objects.requireNonNull(claim);

        Objects.requireNonNull(control);

        if (claim.version() == null

                || claim.version() < 0

                || claim.version() == Long.MAX_VALUE) {

            throw new IllegalArgumentException(
                    "Invalid cancellation claim version"
            );
        }

        try {

            var task = scheduler.scheduleWithFixedDelay(
                    () -> pollOnce(claim, control),
                    0,
                    250,
                    TimeUnit.MILLISECONDS
            );

            return () -> task.cancel(false);

        } catch (RejectedExecutionException exception) {

            if (!scheduler.isShutdown()) {

                throw exception;
            }

            return () -> {};
        }
    }

    void pollOnce(
            ExecutionLifecycleService.ClaimedExecution claim,
            ExecutionControl control
    ) {

        if (control.isCancellationRequested()) {

            return;
        }

        try {

            Boolean requested = jdbc.queryForObject(
                    SQL,
                    Boolean.class,

                    claim.id(),

                    claim.executionId(),

                    claim.jobId(),

                    claim.attemptNumber(),

                    claim.startedAt()
                            .atOffset(ZoneOffset.UTC),

                    Math.addExact(
                            claim.version(),
                            1L
                    )
            );

            if (Boolean.TRUE.equals(requested)) {

                control.cancel();
            }

        } catch (RuntimeException exception) {

            /*
             * A database outage is not authorization
             * to cancel an execution.
             *
             * Keep monitoring while the independent
             * handler deadline remains authoritative.
             */
            log.debug(
                    "Local cancellation polling failed: errorType={}",
                    exception.getClass().getSimpleName()
            );
        }
    }

    @PreDestroy
    @Override
    public void close() {

        scheduler.shutdownNow();
    }
}
