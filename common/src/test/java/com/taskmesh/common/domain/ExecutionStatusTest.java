package com.taskmesh.common.domain;

import java.util.Set;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static com.taskmesh.common.domain.ExecutionStatus.*;
import static org.junit.jupiter.api.Assertions.*;

class ExecutionStatusTest {

    private static final Set<ExecutionStatus>
            TERMINAL_STATUSES = Set.of(
                    SUCCEEDED,
                    CANCELLED,
                    DEAD_LETTER
            );

    private static final Set<ExecutionStatus>
            RETRYABLE_STATUSES = Set.of(
                    FAILED,
                    TIMED_OUT
            );

    @ParameterizedTest
    @EnumSource(ExecutionStatus.class)
    void shouldIdentifyTerminalStatuses(
            ExecutionStatus status
    ) {
        assertEquals(
                TERMINAL_STATUSES.contains(status),
                status.isTerminal()
        );
    }

    @ParameterizedTest
    @EnumSource(ExecutionStatus.class)
    void shouldIdentifyRetryableFailures(
            ExecutionStatus status
    ) {
        assertEquals(
                RETRYABLE_STATUSES.contains(status),
                status.isRetryableFailure()
        );
    }

    @ParameterizedTest
    @EnumSource(ExecutionStatus.class)
    void terminalStatusesMustNotBeRetryable(
            ExecutionStatus status
    ) {
        if (status.isTerminal()) {
            assertFalse(status.isRetryableFailure());
        }
    }
}
