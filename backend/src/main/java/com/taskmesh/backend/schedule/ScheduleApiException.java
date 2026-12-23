package com.taskmesh.backend.schedule;

import org.springframework.http.HttpStatus;

public final class ScheduleApiException extends RuntimeException {

    private final HttpStatus status;

    private final String errorCode;

    private ScheduleApiException(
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

    public static ScheduleApiException notFound() {

        return new ScheduleApiException(
                HttpStatus.NOT_FOUND,
                "SCHEDULE_NOT_FOUND",
                "Schedule not found"
        );
    }

    public static ScheduleApiException jobNotFound() {

        return new ScheduleApiException(
                HttpStatus.NOT_FOUND,
                "JOB_NOT_FOUND",
                "Job not found"
        );
    }

    public static ScheduleApiException forbidden() {

        return new ScheduleApiException(
                HttpStatus.FORBIDDEN,
                "SCHEDULE_ACCESS_DENIED",
                "Schedule access is denied"
        );
    }

    public static ScheduleApiException staleVersion() {

        return new ScheduleApiException(
                HttpStatus.CONFLICT,
                "SCHEDULE_VERSION_CONFLICT",
                "Schedule has changed; reload before updating"
        );
    }

    public static ScheduleApiException invalidTransition() {

        return new ScheduleApiException(
                HttpStatus.CONFLICT,
                "INVALID_SCHEDULE_TRANSITION",
                "Requested schedule transition is not permitted"
        );
    }

    public static ScheduleApiException invalidJobStatus() {

        return new ScheduleApiException(
                HttpStatus.CONFLICT,
                "INVALID_JOB_STATUS",
                "Job status does not permit this scheduling operation"
        );
    }

    public static ScheduleApiException invalidConfiguration() {

        return new ScheduleApiException(
                HttpStatus.BAD_REQUEST,
                "INVALID_SCHEDULE_CONFIGURATION",
                "Schedule configuration is invalid"
        );
    }

    public static ScheduleApiException invalidQuery() {

        return new ScheduleApiException(
                HttpStatus.BAD_REQUEST,
                "INVALID_SCHEDULE_QUERY",
                "Invalid schedule query parameters"
        );
    }

    public static ScheduleApiException noFutureOccurrence() {

        return new ScheduleApiException(
                HttpStatus.CONFLICT,
                "NO_FUTURE_OCCURRENCE",
                "Schedule has no remaining eligible execution time"
        );
    }
}
