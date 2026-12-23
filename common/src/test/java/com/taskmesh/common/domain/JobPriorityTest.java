package com.taskmesh.common.domain;

import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static com.taskmesh.common.domain.JobPriority.*;
import static org.junit.jupiter.api.Assertions.*;

class JobPriorityTest {

    @Test
    void shouldAssignCorrectLowPriorityWeight() {
        assertEquals(10, LOW.getWeight());
    }

    @Test
    void shouldAssignCorrectNormalPriorityWeight() {
        assertEquals(20, NORMAL.getWeight());
    }

    @Test
    void shouldAssignCorrectHighPriorityWeight() {
        assertEquals(30, HIGH.getWeight());
    }

    @Test
    void shouldAssignCorrectCriticalPriorityWeight() {
        assertEquals(40, CRITICAL.getWeight());
    }

    @Test
    void shouldMaintainIncreasingPriorityWeights() {
        assertTrue(
                LOW.getWeight() < NORMAL.getWeight()
        );

        assertTrue(
                NORMAL.getWeight() < HIGH.getWeight()
        );

        assertTrue(
                HIGH.getWeight() < CRITICAL.getWeight()
        );
    }

    @Test
    void shouldSortHighestPriorityFirst() {
        List<JobPriority> priorities =
                Arrays.stream(JobPriority.values())
                        .sorted(
                                Comparator.comparingInt(
                                        JobPriority::getWeight
                                ).reversed()
                        )
                        .toList();

        assertEquals(
                List.of(CRITICAL, HIGH, NORMAL, LOW),
                priorities
        );
    }

    @Test
    void shouldHaveUniquePriorityWeights() {
        long uniqueWeights =
                Arrays.stream(JobPriority.values())
                        .mapToInt(JobPriority::getWeight)
                        .distinct()
                        .count();

        assertEquals(
                JobPriority.values().length,
                uniqueWeights
        );
    }

    @ParameterizedTest
    @EnumSource(JobPriority.class)
    void priorityWeightsMustBePositive(
            JobPriority priority
    ) {
        assertTrue(priority.getWeight() > 0);
    }
}
