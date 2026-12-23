package com.taskmesh.backend.auth;

import com.taskmesh.backend.security.SecurityAuditService;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import static com.taskmesh.backend.auth.AuthDtos.*;

@Service
public class RegistrationWorkflow {

    private final AuthService authService;

    private final SecurityAuditService auditService;

    public RegistrationWorkflow(
            AuthService authService,
            SecurityAuditService auditService
    ) {
        this.authService = authService;
        this.auditService = auditService;
    }

    @Transactional
    public UserResponse register(
            RegisterRequest request,
            String remoteAddress
    ) {

        UserResponse user = authService.register(request);

        auditService.recordAuthentication(
                "AUTH_REGISTER",
                user.id(),
                201,
                remoteAddress
        );

        return user;
    }
}
