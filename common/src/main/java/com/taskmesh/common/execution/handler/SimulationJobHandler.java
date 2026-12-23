package com.taskmesh.common.execution.handler;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.execution.*;

import java.util.Map;

public final class SimulationJobHandler implements JobHandler {

    private static final long MAX_DURATION_MS = 10000;

    private static final long CHECKPOINT_INTERVAL_MS = 25;

    @Override
    public JobType type() {

        return JobType.SIMULATION;
    }

    @Override
    public JobHandlerResult execute(
            JobExecutionContext context
    ) {

        HandlerPayload.validate(
                context,
                type(),
                "durationMs",
                "failureMode"
        );

        Map<String, Object> payload = context.payload();

        long duration = HandlerPayload.integer(
                payload,
                "durationMs",
                0,
                MAX_DURATION_MS
        );

        String failureMode = HandlerPayload.choice(
                payload,
                "failureMode",
                "NONE",
                "NONE",
                "TRANSIENT",
                "PERMANENT"
        );

        long remaining = duration;

        while (remaining > 0) {

            context.checkpoint();

            long sleepTime = Math.min(
                    remaining,
                    CHECKPOINT_INTERVAL_MS
            );

            try {

                Thread.sleep(sleepTime);

            } catch (InterruptedException exception) {

                Thread.currentThread().interrupt();

                throw new JobHandlerException(
                        JobHandlerException.Code.CANCELLED,
                        "Simulation interrupted"
                );
            }

            remaining -= sleepTime;
        }

        context.checkpoint();

        switch (failureMode) {

            case "TRANSIENT" ->
                    throw new JobHandlerException(
                            JobHandlerException.Code.TRANSIENT_FAILURE,
                            "Controlled transient simulation failure"
                    );

            case "PERMANENT" ->
                    throw new JobHandlerException(
                            JobHandlerException.Code.PERMANENT_FAILURE,
                            "Controlled permanent simulation failure"
                    );

            default -> {
            }
        }

        return JobHandlerResult.success(
                Map.of(
                        "handler", type().name(),
                        "processed", true,
                        "durationMs", duration,
                        "attemptNumber", context.attemptNumber()
                )
        );
    }
}
