package com.taskmesh.common.execution;

import java.util.Map;

public record JobHandlerResult(
        Map<String, Object> output
) {

    public JobHandlerResult {

        output = JsonValueSnapshot.copyObject(output);
    }

    public static JobHandlerResult success(
            Map<String, Object> output
    ) {

        return new JobHandlerResult(output);
    }
}
