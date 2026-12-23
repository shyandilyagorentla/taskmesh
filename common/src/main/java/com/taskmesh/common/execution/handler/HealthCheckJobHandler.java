package com.taskmesh.common.execution.handler;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.execution.*;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryUsage;

import java.util.LinkedHashMap;
import java.util.Map;

public final class HealthCheckJobHandler implements JobHandler {

    @Override
    public JobType type() {

        return JobType.HEALTH_CHECK;
    }

    @Override
    public JobHandlerResult execute(
            JobExecutionContext context
    ) {

        HandlerPayload.validate(
                context,
                type(),
                "check"
        );

        String check = HandlerPayload.choice(
                context.payload(),
                "check",
                "ALL",
                "RUNTIME",
                "MEMORY",
                "ALL"
        );

        Map<String, Object> output =
                new LinkedHashMap<>();

        output.put("handler", type().name());
        output.put("status", "UP");
        output.put("check", check);

        if (check.equals("RUNTIME")
                || check.equals("ALL")) {

            context.checkpoint();

            Runtime runtime = Runtime.getRuntime();

            output.put(
                    "runtime",
                    Map.of(
                            "javaVersion",
                            Runtime.version().feature(),

                            "availableProcessors",
                            runtime.availableProcessors(),

                            "uptimeMs",
                            ManagementFactory
                                    .getRuntimeMXBean()
                                    .getUptime()
                    )
            );
        }

        if (check.equals("MEMORY")
                || check.equals("ALL")) {

            context.checkpoint();

            MemoryUsage heap = ManagementFactory
                    .getMemoryMXBean()
                    .getHeapMemoryUsage();

            output.put(
                    "memory",
                    Map.of(
                            "usedBytes", heap.getUsed(),
                            "committedBytes", heap.getCommitted(),
                            "maxBytes", heap.getMax()
                    )
            );
        }

        context.checkpoint();

        return JobHandlerResult.success(output);
    }
}
