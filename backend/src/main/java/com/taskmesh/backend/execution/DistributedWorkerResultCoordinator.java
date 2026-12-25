package com.taskmesh.backend.execution;

import java.util.Objects;
import java.util.Optional;

import com.taskmesh.backend.execution
        .DistributedWorkerResultDiscoveryService.Candidate;

import com.taskmesh.backend.execution
        .DistributedWorkerResultDiscoveryService.Cursor;

/**
 * Coordinates bounded discovery and application of
 * durable worker execution results.
 *
 * Individual result mutations retain their own
 * transactional boundaries.
 */
public final class DistributedWorkerResultCoordinator {

    private final DistributedRuntimeBatchProcessor processor;

    private final DistributedWorkerResultDiscoveryService discovery;

    private final DistributedWorkerResultApplicationService application;

    /*
     * The cursor is advisory and process-local.
     *
     * Durable receipts remain authoritative after
     * process restart or coordinator failure.
     */

    private Optional<Cursor> nextCursor = Optional.empty();

    public DistributedWorkerResultCoordinator(

            DistributedRuntimeBatchProcessor processor,

            DistributedWorkerResultDiscoveryService discovery,

            DistributedWorkerResultApplicationService application

    ) {

        this.processor = Objects.requireNonNull(processor);

        this.discovery = Objects.requireNonNull(discovery);

        this.application = Objects.requireNonNull(application);
    }

    /**
     * Processes a bounded portion of the durable inbox.
     *
     * Synchronization prevents concurrent cycles from
     * changing the same process-local cursor.
     *
     * Database ownership checks remain responsible for
     * correctness across different backend instances.
     */
    public synchronized
    DistributedRuntimeBatchProcessor.RunResult<Cursor> runOnce() {

        var result = processor.<Candidate, Cursor>run(

                nextCursor,

                (limit, cursor) -> {

                    var page = discovery.discover(

                            limit,

                            cursor.orElse(null)
                    );

                    return new DistributedRuntimeBatchProcessor.Page<>(

                            page.candidates(),

                            page.nextCursor()
                    );
                },

                application::apply
        );

        /*
         * Preserve continuation after a partial cycle
         * or discovery failure.
         *
         * Completing the sweep resets the cursor,
         * allowing unresolved receipts to be revisited
         * during the next cycle.
         */

        nextCursor = result.nextCursor();

        return result;
    }

    public synchronized Optional<Cursor> continuationCursor() {

        return nextCursor;
    }
}
