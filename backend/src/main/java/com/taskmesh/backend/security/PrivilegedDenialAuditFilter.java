package com.taskmesh.backend.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.List;
import java.util.regex.Pattern;

import static com.taskmesh.backend.security
        .PrivilegedDenialAuditService.Operation;

import static com.taskmesh.backend.security
        .PrivilegedDenialAuditService.Operation.*;

/**
 * Observes one final HTTP denial per recognized request.
 *
 * Registered only in the public JWT security chain.
 * Authentication endpoints and internal worker endpoints
 * are deliberately outside this policy.
 */
public final class PrivilegedDenialAuditFilter
        extends OncePerRequestFilter {

    private static final Logger log =
            LoggerFactory.getLogger(
                    PrivilegedDenialAuditFilter.class
            );

    private static final String SEGMENT = "[^/]+";

    private record Rule(
            String method,
            Pattern path,
            Operation operation
    ) {}

    private static Rule rule(
            String method,
            String path,
            Operation operation
    ) {

        return new Rule(
                method,
                Pattern.compile(path),
                operation
        );
    }

    private static final List<Rule> RULES = List.of(

            rule("GET", "/api/admin/audit-logs",
                    AUDIT_LIST),

            rule("GET", "/api/admin/audit-logs/" + SEGMENT,
                    AUDIT_DETAILS),

            rule("GET", "/api/admin/users",
                    ACCOUNT_LIST),

            rule("GET", "/api/admin/users/" + SEGMENT,
                    ACCOUNT_DETAILS),

            rule("PUT", "/api/admin/users/"
                    + SEGMENT + "/access",
                    ACCOUNT_ACCESS_UPDATE),

            rule("GET", "/api/admin/workers/" + SEGMENT,
                    WORKER_DETAILS),

            rule("POST", "/api/admin/workers/"
                    + SEGMENT + "/drain",
                    WORKER_DRAIN),

            rule("POST", "/api/jobs",
                    JOB_CREATE),

            rule("PUT", "/api/jobs/" + SEGMENT,
                    JOB_UPDATE),

            rule("POST", "/api/jobs/"
                    + SEGMENT + "/activate",
                    JOB_ACTIVATE),

            rule("POST", "/api/jobs/"
                    + SEGMENT + "/pause",
                    JOB_PAUSE),

            rule("POST", "/api/jobs/"
                    + SEGMENT + "/resume",
                    JOB_RESUME),

            rule("POST", "/api/jobs/"
                    + SEGMENT + "/archive",
                    JOB_ARCHIVE),

            rule("POST", "/api/jobs/"
                    + SEGMENT + "/executions",
                    EXECUTION_CREATE),

            rule("POST", "/api/executions/"
                    + SEGMENT + "/cancel",
                    EXECUTION_CANCEL),

            rule("POST", "/api/executions/"
                    + SEGMENT + "/retry",
                    EXECUTION_RETRY),

            rule("POST", "/api/admin/jobs/"
                    + SEGMENT + "/executions/cancel",
                    EXECUTION_BATCH_CANCEL),

            rule("POST", "/api/dead-letters/"
                    + SEGMENT + "/replay",
                    DEAD_LETTER_REPLAY),

            rule("POST", "/api/jobs/"
                    + SEGMENT + "/schedules",
                    SCHEDULE_CREATE),

            rule("PUT", "/api/schedules/" + SEGMENT,
                    SCHEDULE_UPDATE),

            rule("POST", "/api/schedules/"
                    + SEGMENT + "/pause",
                    SCHEDULE_PAUSE),

            rule("POST", "/api/schedules/"
                    + SEGMENT + "/resume",
                    SCHEDULE_RESUME),

            rule("POST", "/api/schedules/"
                    + SEGMENT + "/cancel",
                    SCHEDULE_CANCEL),

            rule("POST", "/api/dependencies",
                    DEPENDENCY_CREATE),

            rule("PUT", "/api/dependencies/" + SEGMENT,
                    DEPENDENCY_UPDATE),

            rule("POST", "/api/workflows",
                    WORKFLOW_CREATE),

            rule("POST", "/api/workflows/"
                    + SEGMENT + "/cancel",
                    WORKFLOW_CANCEL)
    );

    private final PrivilegedDenialAuditService audits;

    public PrivilegedDenialAuditFilter(
            PrivilegedDenialAuditService audits
    ) {

        this.audits = audits;
    }

    private static Operation classify(
            HttpServletRequest request
    ) {

        String path = request.getRequestURI();

        String context = request.getContextPath();

        if (!context.isEmpty()) {

            if (!path.startsWith(context + "/")) {

                return null;
            }

            path = path.substring(context.length());
        }

        for (Rule rule : RULES) {

            if (rule.method().equals(request.getMethod())

                    && rule.path().matcher(path).matches()) {

                return rule.operation();
            }
        }

        return null;
    }

    private static Long authenticatedActorId() {

        var authentication =
                SecurityContextHolder.getContext()
                        .getAuthentication();

        if (!(authentication
                instanceof JwtAuthenticationToken jwt)

                || !jwt.isAuthenticated()) {

            return null;
        }

        try {

            long actorId = Long.parseLong(
                    jwt.getToken().getSubject()
            );

            return actorId > 0 ? actorId : null;

        } catch (NumberFormatException exception) {

            return null;
        }
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain chain
    ) throws ServletException, IOException {

        Operation operation = classify(request);

        Long actorId = operation == null
                ? null
                : authenticatedActorId();

        chain.doFilter(request, response);

        /*
         * Both handled MVC authorization failures and
         * Spring Security denials converge here.
         *
         * Only the final 403 response is audited.
         */
        if (operation == null

                || actorId == null

                || response.getStatus()
                    != HttpServletResponse.SC_FORBIDDEN) {

            return;
        }

        try {

            audits.recordDenied(actorId, operation);

        } catch (RuntimeException failure) {

            /*
             * A secondary auditing failure must not turn
             * an authorization denial into a successful
             * response or disclose database error details.
             */
            log.error(
                    "Privileged denial audit persistence failed"
            );
        }
    }
}
