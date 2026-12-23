package com.taskmesh.common.execution;

import java.util.Objects;

public final class HandlerInvocation {

    private HandlerInvocation() {
    }

    public static JobHandlerResult execute(
            JobHandlerRegistry registry,
            JobExecutionContext context
    ) throws Exception {

        Objects.requireNonNull(registry);
        Objects.requireNonNull(context);

        // Do not invoke handlers after cancellation
        // or expiration of the execution budget.
        context.checkpoint();

        JobHandler handler = registry.resolve(
                context.jobType()
        );

        JobHandlerResult result =
                Objects.requireNonNull(
                        handler.execute(context),
                        "Handler returned no result"
                );

        // A successful handler return must not
        // override cancellation or an expired deadline.
        context.checkpoint();

        return result;
    }
}
