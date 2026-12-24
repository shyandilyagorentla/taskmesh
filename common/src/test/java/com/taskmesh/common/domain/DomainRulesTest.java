package com.taskmesh.common.domain;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class DomainRulesTest {

    private static final Set<ExecutionStatus> TERMINAL_STATUSES =
            Set.of(
                    ExecutionStatus.SUCCEEDED,
                    ExecutionStatus.CANCELLED,
                    ExecutionStatus.DEAD_LETTER
            );

    // ========================================
    // DEPENDENCY TYPE TESTS
    // ========================================

    @ParameterizedTest
    @EnumSource(ExecutionStatus.class)
    void shouldEvaluateSuccessDependency(
            ExecutionStatus status
    ) {

        assertEquals(
                status == ExecutionStatus.SUCCEEDED,
                DependencyType.ON_SUCCESS
                        .isSatisfiedBy(status)
        );
    }

    @ParameterizedTest
    @EnumSource(ExecutionStatus.class)
    void shouldEvaluateCompletionDependency(
            ExecutionStatus status
    ) {

        assertEquals(
                TERMINAL_STATUSES.contains(status),
                DependencyType.ON_COMPLETION
                        .isSatisfiedBy(status)
        );
    }

    @Test
    void shouldRejectNullSuccessDependencyStatus() {

        assertFalse(
                DependencyType.ON_SUCCESS
                        .isSatisfiedBy(null)
        );
    }

    @Test
    void shouldRejectNullCompletionDependencyStatus() {

        assertFalse(
                DependencyType.ON_COMPLETION
                        .isSatisfiedBy(null)
        );
    }

    // ========================================
    // LOG LEVEL TESTS
    // ========================================

    private static int expectedSeverity(
            LogLevel level
    ) {

        return switch (level) {
            case TRACE -> 10;
            case DEBUG -> 20;
            case INFO -> 30;
            case WARN -> 40;
            case ERROR -> 50;
        };
    }

    static Stream<Arguments> logLevelPairs() {

        return Arrays.stream(LogLevel.values())
                .flatMap(actual ->
                        Arrays.stream(LogLevel.values())
                                .map(minimum ->
                                        Arguments.of(
                                                actual,
                                                minimum
                                        )
                                )
                );
    }

    @ParameterizedTest
    @EnumSource(LogLevel.class)
    void shouldExposeCorrectSeverity(
            LogLevel level
    ) {

        assertEquals(
                expectedSeverity(level),
                level.getSeverity()
        );
    }

    @ParameterizedTest
    @MethodSource("logLevelPairs")
    void shouldCompareLogSeverity(
            LogLevel actual,
            LogLevel minimum
    ) {

        boolean expected =
                expectedSeverity(actual)
                        >= expectedSeverity(minimum);

        assertEquals(
                expected,
                actual.isAtLeast(minimum)
        );
    }

    @ParameterizedTest
    @EnumSource(LogLevel.class)
    void shouldRejectNullMinimumLogLevel(
            LogLevel level
    ) {

        assertFalse(level.isAtLeast(null));
    }

    // ========================================
    // OUTBOX STATUS TESTS
    // ========================================

    @ParameterizedTest
    @EnumSource(OutboxStatus.class)
    void shouldEvaluateOutboxStatus(
            OutboxStatus status
    ) {

        boolean terminal =
                status == OutboxStatus.PUBLISHED
                        || status == OutboxStatus.FAILED
                        || status == OutboxStatus.SUPPRESSED;

        assertEquals(
                terminal,
                status.isTerminal()
        );

        assertEquals(
                status == OutboxStatus.PENDING,
                status.isPublishable()
        );

        assertEquals(
                status == OutboxStatus.PROCESSING,
                status.isClaimed()
        );
    }

    // ========================================
    // LEASE STATUS TESTS
    // ========================================

    @ParameterizedTest
    @EnumSource(LeaseStatus.class)
    void shouldEvaluateLeaseStatus(
            LeaseStatus status
    ) {

        assertEquals(
                status == LeaseStatus.ACTIVE,
                status.isActive()
        );

        assertEquals(
                status != LeaseStatus.ACTIVE,
                status.isTerminal()
        );
    }
}
