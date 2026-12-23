package com.taskmesh.common.domain;

public enum JobPriority {

    LOW(10),
    NORMAL(20),
    HIGH(30),
    CRITICAL(40);

    private final int weight;

    JobPriority(int weight) {
        this.weight = weight;
    }

    public int getWeight() {
        return weight;
    }
}
