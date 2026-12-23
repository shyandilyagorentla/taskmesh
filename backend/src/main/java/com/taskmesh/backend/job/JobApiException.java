package com.taskmesh.backend.job;

import org.springframework.http.HttpStatus;

public final class JobApiException extends RuntimeException {

    private final HttpStatus status;

    private final String errorCode;

    private JobApiException(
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

    public static JobApiException notFound() {

        return new JobApiException(
                HttpStatus.NOT_FOUND,
                "JOB_NOT_FOUND",
                "Job not found"
        );
    }

    public static JobApiException forbidden() {

        return new JobApiException(
                HttpStatus.FORBIDDEN,
                "JOB_ACCESS_DENIED",
                "Access to this job is denied"
        );
    }

    public static JobApiException staleVersion() {

        return new JobApiException(
                HttpStatus.CONFLICT,
                "JOB_VERSION_CONFLICT",
                "Job has changed; reload before updating"
        );
    }

    public static JobApiException invalidTransition() {

        return new JobApiException(
                HttpStatus.CONFLICT,
                "INVALID_JOB_TRANSITION",
                "Requested job status transition is not permitted"
        );
    }

    public static JobApiException invalidConfiguration() {

        return new JobApiException(
                HttpStatus.BAD_REQUEST,
                "INVALID_JOB_CONFIGURATION",
                "Job configuration is invalid"
        );
    }

    public static JobApiException payloadTooLarge() {

        return new JobApiException(
                HttpStatus.BAD_REQUEST,
                "JOB_PAYLOAD_TOO_LARGE",
                "Job payload exceeds the permitted size"
        );
    }

    public static JobApiException invalidQuery() {

        return new JobApiException(
                HttpStatus.BAD_REQUEST,
                "INVALID_JOB_QUERY",
                "Invalid job filtering or pagination parameters"
        );
    }
}
