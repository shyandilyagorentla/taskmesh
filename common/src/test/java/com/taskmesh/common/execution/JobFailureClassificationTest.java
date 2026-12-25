package com.taskmesh.common.execution;

import com.taskmesh.common.domain.ExecutionStatus;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class JobFailureClassificationTest {

    @ParameterizedTest
    @CsvSource({
        "INVALID_PAYLOAD, false, FAILED",
        "HANDLER_NOT_FOUND, false, FAILED",
        "PERMANENT_FAILURE, false, FAILED",
        "TRANSIENT_FAILURE, true, FAILED",
        "TIMED_OUT, true, TIMED_OUT",
        "CANCELLED, false, CANCELLED"
    })
    void shouldClassifyEveryHandlerFailure(
            JobHandlerException.Code code,
            boolean retryable,
            ExecutionStatus expectedStatus
    ) {

        String sensitiveMessage =
                "Internal handler details must not escape";

        var exception = new JobHandlerException(
                code,
                sensitiveMessage
        );

        var outcome =
                HandlerExecutionOutcome.classify(exception);

        assertFalse(outcome.successful());

        assertNull(outcome.result());

        assertEquals(code, outcome.errorCode());

        assertEquals(
                retryable,
                code.isRetryable()
        );

        assertEquals(
                retryable,
                exception.isRetryable()
        );

        assertEquals(
                retryable,
                outcome.retryable()
        );

        assertEquals(
                expectedStatus,
                outcome.status()
        );

        assertNotNull(outcome.errorMessage());

        assertFalse(outcome.errorMessage().isBlank());

        assertFalse(
                outcome.errorMessage()
                        .contains(sensitiveMessage)
        );
    }

    @Test
    void shouldNeverClassifySuccessfulOutcomeAsRetryable() {

        var outcome = HandlerExecutionOutcome.success(
                JobHandlerResult.success(
                        Map.of("processed", true)
                )
        );

        assertTrue(outcome.successful());

        assertFalse(outcome.retryable());

        assertNull(outcome.errorCode());

        assertNull(outcome.errorMessage());

        assertEquals(
                ExecutionStatus.SUCCEEDED,
                outcome.status()
        );
    }
}
