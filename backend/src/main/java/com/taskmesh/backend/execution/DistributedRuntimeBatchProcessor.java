package com.taskmesh.backend.execution;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.transaction.support
        .TransactionSynchronizationManager;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import java.util.function.BiFunction;
import java.util.function.IntFunction;
import java.util.function.Predicate;

/**
 * Bounded, non-transactional orchestration of
 * independent distributed lifecycle operations.
 *
 * Transaction ownership remains with the individual
 * discovery and lifecycle services.
 */
public final class DistributedRuntimeBatchProcessor {

    private static final Logger log =
            LoggerFactory.getLogger(
                    DistributedRuntimeBatchProcessor.class
            );

    private final DistributedRuntimeSettings settings;

    public DistributedRuntimeBatchProcessor(
            DistributedRuntimeSettings settings
    ) {

        this.settings =
                Objects.requireNonNull(settings);
    }

    public record Page<T, C>(

            List<T> candidates,

            Optional<C> nextCursor

    ) {

        public Page {

            candidates = List.copyOf(candidates);

            Objects.requireNonNull(nextCursor);
        }
    }

    public record RunResult<C>(

            int pages,

            int discovered,

            int applied,

            int skipped,

            int failed,

            Optional<C> nextCursor,

            Optional<String> discoveryFailure

    ) {

        public RunResult {

            Objects.requireNonNull(nextCursor);

            Objects.requireNonNull(discoveryFailure);

            if (pages < 0

                    || discovered < 0

                    || applied < 0

                    || skipped < 0

                    || failed < 0

                    || discovered != applied + skipped + failed) {

                throw new IllegalArgumentException(
                        "Invalid runtime processing summary"
                );
            }
        }

        public boolean degraded() {

            return failed > 0
                    || discoveryFailure.isPresent();
        }

        public boolean sweepCompleted() {

            return nextCursor.isEmpty()
                    && discoveryFailure.isEmpty();
        }
    }

    /**
     * Processes one bounded non-paginated discovery batch.
     */
    public <T> RunResult<Void> runBatch(

            IntFunction<List<T>> discovery,

            Predicate<T> operation

    ) {

        Objects.requireNonNull(discovery);

        return this.<T, Void>run(

                Optional.empty(),

                (limit, cursor) -> new Page<>(

                        discovery.apply(limit),

                        Optional.empty()
                ),

                operation
        );
    }

    /**
     * Processes bounded discovery pages.
     *
     * A continuation cursor can be retained by
     * the coordinator between scheduled cycles.
     */
    public <T, C> RunResult<C> run(

            Optional<C> startCursor,

            BiFunction<Integer, Optional<C>, Page<T, C>>
                    discovery,

            Predicate<T> operation

    ) {

        Objects.requireNonNull(startCursor);

        Objects.requireNonNull(discovery);

        Objects.requireNonNull(operation);

        if (TransactionSynchronizationManager
                .isActualTransactionActive()) {

            throw new IllegalStateException(

                    "Runtime batch processing must not "
                            + "run inside an enclosing transaction"
            );
        }

        int pages = 0;

        int discovered = 0;

        int applied = 0;

        int skipped = 0;

        int failed = 0;

        Optional<C> cursor = startCursor;

        Optional<String> discoveryFailure =
                Optional.empty();

        Set<C> visited = new HashSet<>();

        startCursor.ifPresent(visited::add);

        while (pages < settings.maxPagesPerTick()) {

            Page<T, C> page;

            try {

                page = Objects.requireNonNull(

                        discovery.apply(

                                settings.batchSize(),

                                cursor
                        ),

                        "Discovery returned a null page"
                );

                validatePage(page, visited);

            } catch (RuntimeException exception) {

                discoveryFailure = Optional.of(

                        exception.getClass()
                                .getSimpleName()
                );

                log.warn(

                        "Runtime discovery failed: "
                                + "pages={}, discovered={}, errorType={}",

                        pages,

                        discovered,

                        exception.getClass()
                                .getSimpleName()
                );

                break;
            }

            pages++;

            discovered += page.candidates().size();

            for (T candidate : page.candidates()) {

                try {

                    if (operation.test(candidate)) {

                        applied++;

                    } else {

                        skipped++;
                    }

                } catch (RuntimeException exception) {

                    failed++;

                    /*
                     * Do not expose job payloads, result
                     * contents or infrastructure credentials.
                     */

                    log.warn(

                            "Runtime candidate processing failed: "
                                    + "page={}, errorType={}",

                            pages,

                            exception.getClass()
                                    .getSimpleName()
                    );
                }
            }

            cursor = page.nextCursor();

            if (cursor.isEmpty()) {

                break;
            }

            visited.add(cursor.orElseThrow());
        }

        return new RunResult<>(

                pages,

                discovered,

                applied,

                skipped,

                failed,

                cursor,

                discoveryFailure
        );
    }

    private <T, C> void validatePage(

            Page<T, C> page,

            Set<C> visited

    ) {

        if (page.candidates().size()
                > settings.batchSize()) {

            throw new IllegalStateException(

                    "Discovery exceeded the runtime batch size"
            );
        }

        if (page.nextCursor().isPresent()) {

            if (page.candidates().isEmpty()) {

                throw new IllegalStateException(

                        "Empty discovery page cannot "
                                + "contain a continuation cursor"
                );
            }

            if (visited.contains(

                    page.nextCursor().orElseThrow()

            )) {

                throw new IllegalStateException(

                        "Repeated runtime discovery cursor"
                );
            }
        }
    }
}
