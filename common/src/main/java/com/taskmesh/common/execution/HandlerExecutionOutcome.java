package com.taskmesh.common.execution;

import com.taskmesh.common.domain.ExecutionStatus;
import com.taskmesh.common.execution.JobHandlerException;
import com.taskmesh.common.execution.JobHandlerResult;

import java.util.Objects;

public record HandlerExecutionOutcome(

        JobHandlerResult result,

        JobHandlerException.Code errorCode,

        String errorMessage

) {

    public HandlerExecutionOutcome {

        if (result != null) {

            if (errorCode != null || errorMessage != null) {

                throw new IllegalArgumentException(
                        "Successful outcome cannot contain an error"
                );
            }

        } else {

            Objects.requireNonNull(errorCode);
            Objects.requireNonNull(errorMessage);

            if (errorMessage.isBlank()
                    || errorMessage.length() > 4000) {

                throw new IllegalArgumentException(
                        "Invalid execution error message"
                );
            }
        }
    }

    public static HandlerExecutionOutcome success(
            JobHandlerResult result
    ) {

        return new HandlerExecutionOutcome(
                Objects.requireNonNull(result),
                null,
                null
        );
    }

    public static HandlerExecutionOutcome failure(
            JobHandlerException.Code code,
            String message
    ) {

        return new HandlerExecutionOutcome(
                null,
                code,
                message
        );
    }

    public boolean successful() {

        return result != null;
    }

    public boolean retryable() {

        return errorCode != null
                && errorCode.isRetryable();
    }

    public ExecutionStatus status() {

        if (successful()) {

            return ExecutionStatus.SUCCEEDED;
        }

        return switch (errorCode) {

            case TIMED_OUT ->
                    ExecutionStatus.TIMED_OUT;

            case CANCELLED ->
                    ExecutionStatus.CANCELLED;

            default ->
                    ExecutionStatus.FAILED;
        };
    }

    public static HandlerExecutionOutcome classify(
            JobHandlerException exception
    ) {

        String message = switch (exception.getCode()) {

            case INVALID_PAYLOAD ->
                    "Handler payload validation failed";

            case HANDLER_NOT_FOUND ->
                    "Required job handler is unavailable";

            case PERMANENT_FAILURE ->
                    "Handler reported a permanent failure";

            case TRANSIENT_FAILURE ->
                    "Handler reported a transient failure";

            case TIMED_OUT ->
                    "Execution deadline exceeded";

            case CANCELLED ->
                    "Execution cancellation requested";
        };

        return HandlerExecutionOutcome.failure(
                exception.getCode(),
                message
        );
    }
}
