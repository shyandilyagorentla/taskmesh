package com.taskmesh.worker.assignment;

public record WorkerAssignmentConsumerIdentity(
        String workerId
) {

    private static final String GROUP_PREFIX =
            "taskmesh-assignment-worker-v1-";

    public WorkerAssignmentConsumerIdentity {

        if (workerId == null
                || !workerId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )) {

            throw new IllegalArgumentException(
                    "Invalid assignment consumer worker ID"
            );
        }
    }

    public String groupId() {

        return GROUP_PREFIX + workerId;
    }

    public String clientIdPrefix() {

        return "taskmesh-assignment-" + workerId;
    }
}
