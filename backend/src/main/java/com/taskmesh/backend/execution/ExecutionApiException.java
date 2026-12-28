package com.taskmesh.backend.execution;

import org.springframework.http.HttpStatus;

public final class ExecutionApiException extends RuntimeException {

    private final HttpStatus status;

    private final String errorCode;

    private ExecutionApiException(
            HttpStatus status,
            String errorCode,
            String message
    ) {
        super(message);

        this.status = status;
        this.errorCode = errorCode;
    }

    public HttpStatus getStatus() {
        return status;
    }

    public String getErrorCode() {
        return errorCode;
    }

    public static ExecutionApiException notFound() {

        return new ExecutionApiException(
                HttpStatus.NOT_FOUND,
                "EXECUTION_NOT_FOUND",
                "Execution not found"
        );
    }

    public static ExecutionApiException jobNotFound() {

        return new ExecutionApiException(
                HttpStatus.NOT_FOUND,
                "JOB_NOT_FOUND",
                "Job not found"
        );
    }

    public static ExecutionApiException forbidden() {

        return new ExecutionApiException(
                HttpStatus.FORBIDDEN,
                "EXECUTION_ACCESS_DENIED",
                "Execution access is denied"
        );
    }

    public static ExecutionApiException staleVersion() {

        return new ExecutionApiException(
                HttpStatus.CONFLICT,
                "EXECUTION_VERSION_CONFLICT",
                "Execution has changed; reload before updating"
        );
    }

    public static ExecutionApiException invalidTransition() {

        return new ExecutionApiException(
                HttpStatus.CONFLICT,
                "INVALID_EXECUTION_TRANSITION",
                "Requested execution transition is not permitted"
        );
    }

    public static ExecutionApiException invalidJobStatus() {

        return new ExecutionApiException(
                HttpStatus.CONFLICT,
                "INVALID_JOB_STATUS",
                "Only active jobs can be triggered"
        );
    }

    public static ExecutionApiException retryNotDue() {

        return new ExecutionApiException(
                HttpStatus.CONFLICT,
                "EXECUTION_RETRY_NOT_DUE",
                "Execution retry is not yet due"
        );
    }

    public static ExecutionApiException retryUnavailable() {

        return new ExecutionApiException(
                HttpStatus.CONFLICT,
                "EXECUTION_RETRY_UNAVAILABLE",
                "Execution retry cannot currently be advanced"
        );
    }

    public static ExecutionApiException invalidQuery() {

        return new ExecutionApiException(
                HttpStatus.BAD_REQUEST,
                "INVALID_EXECUTION_QUERY",
                "Invalid execution query parameters"
        );
    }
}
