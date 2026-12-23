package com.taskmesh.common.event;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;

public enum KafkaTopic {

    JOBS(
            "taskmesh.jobs.v1",
            KeyType.JOB_ID
    ),

    SCHEDULES(
            "taskmesh.schedules.v1",
            KeyType.SCHEDULE_ID
    ),

    EXECUTIONS(
            "taskmesh.executions.v1",
            KeyType.EXECUTION_UUID
    ),

    ASSIGNMENTS(
            "taskmesh.assignments.v1",
            KeyType.EXECUTION_UUID
    ),

    WORKERS(
            "taskmesh.workers.v1",
            KeyType.WORKER_ID
    ),

    WORKER_RESULTS(
            "taskmesh.worker-results.v1",
            KeyType.EXECUTION_UUID
    );

    public enum KeyType {

        JOB_ID,
        SCHEDULE_ID,
        EXECUTION_UUID,
        WORKER_ID
    }

    private final String topicName;

    private final KeyType keyType;

    KafkaTopic(
            String topicName,
            KeyType keyType
    ) {

        this.topicName = topicName;
        this.keyType = keyType;
    }

    public String topicName() {

        return topicName;
    }

    public KeyType keyType() {

        return keyType;
    }

    public static KafkaTopic fromName(String name) {

        Objects.requireNonNull(name);

        return Arrays.stream(values())
                .filter(topic ->
                        topic.topicName.equals(name)
                )
                .findFirst()
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Unknown TaskMesh Kafka topic"
                        )
                );
    }

    public static List<String> topicNames() {

        return Arrays.stream(values())
                .map(KafkaTopic::topicName)
                .toList();
    }
}
