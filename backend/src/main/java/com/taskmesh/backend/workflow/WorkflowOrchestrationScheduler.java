package com.taskmesh.backend.workflow;

import static com.taskmesh.backend.observability.RuntimeMetrics.Operation.*;
import static com.taskmesh.backend.observability.RuntimeMetrics.Outcome.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Value;

import org.springframework.boot.autoconfigure.condition
        .ConditionalOnProperty;

import org.springframework.scheduling.annotation.Scheduled;

import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Objects;

@Component
@ConditionalOnProperty(

        prefix = "taskmesh.workflow.scheduler",

        name = "enabled",

        havingValue = "true",

        matchIfMissing = false
)
public class WorkflowOrchestrationScheduler {

    private static final Logger log =
            LoggerFactory.getLogger(
                    WorkflowOrchestrationScheduler.class
            );

    public record TickResult(

            int pages,

            int attemptedRuns,

            int failedRuns,

            int reconciledNodes,

            int releasedNodes,

            int skippedNodes,

            boolean discoveryFailed,

            long nextCursor

    ) {}

    private final WorkflowRepository workflows;

    private final WorkflowOrchestrationProcessor processor;

    private final int pageSize;

    private final int maxPagesPerTick;

    private final int releaseLimit;

    private long nextCursor = 0;

    private com.taskmesh.backend.observability.RuntimeMetrics runtimeMetrics =
            com.taskmesh.backend.observability.RuntimeMetrics.disabled();

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    void configureRuntimeMetrics(com.taskmesh.backend.observability.RuntimeMetrics metrics) {
        this.runtimeMetrics = metrics;
    }

    public WorkflowOrchestrationScheduler(

            WorkflowRepository workflows,

            WorkflowOrchestrationProcessor processor,

            @Value("${taskmesh.workflow.scheduler.page-size:20}")
            int pageSize,

            @Value("${taskmesh.workflow.scheduler.max-pages-per-tick:2}")
            int maxPagesPerTick,

            @Value("${taskmesh.workflow.scheduler.release-limit:20}")
            int releaseLimit

    ) {

        this.workflows =
                Objects.requireNonNull(workflows);

        this.processor =
                Objects.requireNonNull(processor);

        if (pageSize < 1 || pageSize > 100) {

            throw new IllegalArgumentException(
                    "Invalid workflow scheduler page size"
            );
        }

        if (maxPagesPerTick < 1

                || maxPagesPerTick > 20) {

            throw new IllegalArgumentException(
                    "Invalid workflow scheduler page limit"
            );
        }

        if (releaseLimit < 1

                || releaseLimit >
                    WorkflowNodeReleaseService.MAX_RELEASE_BATCH) {

            throw new IllegalArgumentException(
                    "Invalid workflow scheduler release limit"
            );
        }

        this.pageSize = pageSize;

        this.maxPagesPerTick = maxPagesPerTick;

        this.releaseLimit = releaseLimit;
    }

    @Scheduled(

            fixedDelayString =
                    "${taskmesh.workflow.scheduler.fixed-delay-ms:1000}",

            initialDelayString =
                    "${taskmesh.workflow.scheduler.initial-delay-ms:3000}"
    )
    public void tick() {

        TickResult result = runOnce();

        if (result.reconciledNodes() > 0

                || result.releasedNodes() > 0

                || result.skippedNodes() > 0

                || result.failedRuns() > 0) {

            log.debug(

                    "Workflow tick: attempted={}, failed={}, "
                            + "reconciled={}, released={}, skipped={}, cursor={}",

                    result.attemptedRuns(),

                    result.failedRuns(),

                    result.reconciledNodes(),

                    result.releasedNodes(),

                    result.skippedNodes(),

                    result.nextCursor()
            );
        }
    }

    /*
     * Deliberately not transactional.
     *
     * Every processor invocation owns a separate
     * transaction when called by this scheduler.
     */

    public synchronized TickResult runOnce() {
        var result = runtimeMetrics.observe(WORKFLOW, this::runWorkflow,
                value -> value.discoveryFailed() || value.failedRuns() > 0 ? DEGRADED : SUCCESS);
        runtimeMetrics.mutations(WORKFLOW, result.releasedNodes());
        return result;
    }

    private TickResult runWorkflow() {

        int pages = 0;

        int attemptedRuns = 0;

        int failedRuns = 0;

        int reconciledNodes = 0;

        int releasedNodes = 0;

        int skippedNodes = 0;

        boolean discoveryFailed = false;

        while (pages < maxPagesPerTick) {

            final List<Long> runIds;

            try {

                runIds = workflows.findActiveRunIds(

                        nextCursor,

                        pageSize
                );

            } catch (RuntimeException exception) {

                discoveryFailed = true;

                log.warn(

                        "Workflow discovery failed at cursor {}: {}",

                        nextCursor,

                        exception.getClass().getSimpleName()
                );

                break;
            }

            pages++;

            if (runIds.isEmpty()) {

                nextCursor = 0;

                break;
            }

            for (long runId : runIds) {

                attemptedRuns++;

                try {

                    var result = processor.process(

                            runId,

                            releaseLimit
                    );

                    reconciledNodes +=
                            result.reconciledNodes();

                    releasedNodes +=
                            result.releasedNodes();

                    skippedNodes +=
                            result.skippedNodes();

                } catch (RuntimeException exception) {

                    failedRuns++;

                    log.warn(

                            "Workflow processing failed for run {}: {}",

                            runId,

                            exception.getClass().getSimpleName()
                    );
                }

                /*
                 * Advance even if a run failed.
                 *
                 * The failed run remains discoverable
                 * during the next complete sweep.
                 */

                nextCursor = runId;
            }

            if (runIds.size() < pageSize) {

                nextCursor = 0;

                break;
            }
        }

        return new TickResult(

                pages,

                attemptedRuns,

                failedRuns,

                reconciledNodes,

                releasedNodes,

                skippedNodes,

                discoveryFailed,

                nextCursor
        );
    }
}
