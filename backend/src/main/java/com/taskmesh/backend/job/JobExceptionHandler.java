package com.taskmesh.backend.job;

import org.springframework.core.annotation.Order;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;

import org.springframework.http.converter.HttpMessageNotReadableException;

import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.Map;
import java.util.TreeMap;

@Order(-1)
@RestControllerAdvice(
        basePackages = "com.taskmesh.backend.job"
)
public class JobExceptionHandler {

    @ExceptionHandler(
            org.springframework.web.method.annotation.
                    MethodArgumentTypeMismatchException.class
    )
    public ResponseEntity<ProblemDetail> handleInvalidParameter() {

        return handleJobException(
                JobApiException.invalidQuery()
        );
    }


    @ExceptionHandler(
            org.springframework.dao.OptimisticLockingFailureException.class
    )
    public ResponseEntity<ProblemDetail> handleOptimisticLock() {

        return handleJobException(
                JobApiException.staleVersion()
        );
    }


    @ExceptionHandler(JobApiException.class)
    public ResponseEntity<ProblemDetail> handleJobException(
            JobApiException exception
    ) {

        ProblemDetail problem =
                ProblemDetail.forStatusAndDetail(
                        exception.getStatus(),
                        exception.getMessage()
                );

        problem.setTitle(
                exception.getStatus().getReasonPhrase()
        );

        problem.setProperty(
                "errorCode",
                exception.getErrorCode()
        );

        return ResponseEntity
                .status(exception.getStatus())
                .body(problem);
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ProblemDetail> handleValidation(
            MethodArgumentNotValidException exception
    ) {

        Map<String, String> fieldErrors =
                new TreeMap<>();

        exception.getBindingResult()
                .getFieldErrors()
                .forEach(error ->
                        fieldErrors.putIfAbsent(
                                error.getField(),
                                error.getDefaultMessage() == null
                                        ? "Invalid value"
                                        : error.getDefaultMessage()
                        )
                );

        ProblemDetail problem =
                ProblemDetail.forStatusAndDetail(
                        HttpStatus.BAD_REQUEST,
                        "Job request validation failed"
                );

        problem.setTitle("Validation failed");

        problem.setProperty(
                "errorCode",
                "VALIDATION_FAILED"
        );

        problem.setProperty(
                "fieldErrors",
                fieldErrors
        );

        return ResponseEntity
                .badRequest()
                .body(problem);
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ProblemDetail> handleMalformedRequest(
            HttpMessageNotReadableException exception
    ) {

        ProblemDetail problem =
                ProblemDetail.forStatusAndDetail(
                        HttpStatus.BAD_REQUEST,
                        "Request contains invalid JSON or unsupported values"
                );

        problem.setTitle("Invalid request");

        problem.setProperty(
                "errorCode",
                "INVALID_REQUEST_BODY"
        );

        return ResponseEntity
                .badRequest()
                .body(problem);
    }
}
