package com.taskmesh.backend.execution;

import org.springframework.core.annotation.Order;
import org.springframework.dao.OptimisticLockingFailureException;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;

import org.springframework.http.converter.HttpMessageNotReadableException;

import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import java.util.Map;
import java.util.TreeMap;

@Order(-1)
@RestControllerAdvice(
        basePackages = "com.taskmesh.backend.execution"
)
public class ExecutionExceptionHandler {

    @ExceptionHandler(ExecutionApiException.class)
    public ResponseEntity<ProblemDetail> handleExecutionException(
            ExecutionApiException exception
    ) {

        ProblemDetail problem =
                ProblemDetail.forStatusAndDetail(
                        exception.getStatus(),
                        exception.getMessage()
                );

        problem.setProperty(
                "errorCode",
                exception.getErrorCode()
        );

        return ResponseEntity
                .status(exception.getStatus())
                .body(problem);
    }

    @ExceptionHandler(OptimisticLockingFailureException.class)
    public ResponseEntity<ProblemDetail> handleOptimisticLock() {

        return handleExecutionException(
                ExecutionApiException.staleVersion()
        );
    }

    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public ResponseEntity<ProblemDetail> handleInvalidParameter() {

        return handleExecutionException(
                ExecutionApiException.invalidQuery()
        );
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ProblemDetail> handleValidation(
            MethodArgumentNotValidException exception
    ) {

        Map<String, String> errors = new TreeMap<>();

        exception.getBindingResult()
                .getFieldErrors()
                .forEach(error ->
                        errors.putIfAbsent(
                                error.getField(),
                                error.getDefaultMessage() == null
                                        ? "Invalid value"
                                        : error.getDefaultMessage()
                        )
                );

        ProblemDetail problem =
                ProblemDetail.forStatusAndDetail(
                        HttpStatus.BAD_REQUEST,
                        "Execution request validation failed"
                );

        problem.setTitle("Validation failed");

        problem.setProperty(
                "errorCode",
                "VALIDATION_FAILED"
        );

        problem.setProperty("fieldErrors", errors);

        return ResponseEntity
                .badRequest()
                .body(problem);
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ProblemDetail> handleMalformedRequest() {

        ProblemDetail problem =
                ProblemDetail.forStatusAndDetail(
                        HttpStatus.BAD_REQUEST,
                        "Request contains invalid JSON or unsupported values"
                );

        problem.setProperty(
                "errorCode",
                "INVALID_REQUEST_BODY"
        );

        return ResponseEntity
                .badRequest()
                .body(problem);
    }
}
