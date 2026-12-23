package com.taskmesh.backend.auth;

import com.taskmesh.backend.security.AuthRateLimiter;
import com.taskmesh.backend.security.AuthRateLimiter.RateLimitExceededException;
import com.taskmesh.backend.security.SecurityAuditService;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;

import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;

import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.function.Function;
import java.util.function.Supplier;

import static com.taskmesh.backend.auth.AuthDtos.*;

@RestController
public class AuthController {

    private final AuthService authService;

    private final RegistrationWorkflow registrationWorkflow;

    private final AuthRateLimiter rateLimiter;

    private final SecurityAuditService auditService;

    public AuthController(
            AuthService authService,
            AuthRateLimiter rateLimiter,
            SecurityAuditService auditService,
            RegistrationWorkflow registrationWorkflow
    ) {

        this.authService = authService;
        this.rateLimiter = rateLimiter;
        this.auditService = auditService;
        this.registrationWorkflow = registrationWorkflow;
    }

    @PostMapping("/api/auth/register")
    @ResponseStatus(HttpStatus.CREATED)
    public UserResponse register(
            @Valid @RequestBody RegisterRequest request,
            HttpServletRequest httpRequest
    ) {

        return auditedAuthentication(
                "AUTH_REGISTER",
                httpRequest,
                201,
                () -> {

                    rateLimiter.checkRegistration(
                            httpRequest.getRemoteAddr()
                    );

                    return registrationWorkflow.register(
                            request,
                            httpRequest.getRemoteAddr()
                    );
                },
                UserResponse::id,
                false
        );
    }

    @PostMapping("/api/auth/login")
    public LoginResponse login(
            @Valid @RequestBody LoginRequest request,
            HttpServletRequest httpRequest
    ) {

        return auditedAuthentication(
                "AUTH_LOGIN",
                httpRequest,
                200,
                () -> {

                    rateLimiter.checkLogin(
                            httpRequest.getRemoteAddr(),
                            request.email()
                    );

                    return authService.login(request);
                },
                response -> response.user().id(),
                true
        );
    }

    @GetMapping("/api/users/me")
    public UserResponse currentUser(
            @AuthenticationPrincipal Jwt jwt
    ) {

        return authService.getCurrentUser(
                Long.valueOf(jwt.getSubject())
        );
    }

    private <T> T auditedAuthentication(
            String action,
            HttpServletRequest request,
            int successStatus,
            Supplier<T> operation,
            Function<T, Long> userIdExtractor,
            boolean recordSuccess
    ) {

        T result;

        try {

            result = operation.get();

        } catch (RateLimitExceededException exception) {

            auditService.recordAuthentication(
                    action,
                    null,
                    429,
                    request.getRemoteAddr()
            );

            throw exception;

        } catch (ResponseStatusException exception) {

            auditService.recordAuthentication(
                    action,
                    null,
                    exception.getStatusCode().value(),
                    request.getRemoteAddr()
            );

            throw exception;
        }

        if (recordSuccess) {

            auditService.recordAuthentication(
                    action,
                    userIdExtractor.apply(result),
                    successStatus,
                    request.getRemoteAddr()
            );
        }

        return result;
    }

    @ExceptionHandler(RateLimitExceededException.class)
    public ResponseEntity<ProblemDetail> handleRateLimit(
            RateLimitExceededException exception
    ) {

        ProblemDetail problem =
                ProblemDetail.forStatusAndDetail(
                        HttpStatus.TOO_MANY_REQUESTS,
                        "Too many authentication attempts. "
                                + "Try again later."
                );

        problem.setTitle("Rate limit exceeded");

        problem.setProperty(
                "retryAfterSeconds",
                exception.getRetryAfterSeconds()
        );

        return ResponseEntity
                .status(HttpStatus.TOO_MANY_REQUESTS)
                .header(
                        HttpHeaders.RETRY_AFTER,
                        Long.toString(
                                exception.getRetryAfterSeconds()
                        )
                )
                .header(
                        HttpHeaders.CACHE_CONTROL,
                        "no-store"
                )
                .body(problem);
    }
}
