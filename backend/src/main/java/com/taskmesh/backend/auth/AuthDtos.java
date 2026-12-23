package com.taskmesh.backend.auth;

import com.taskmesh.common.domain.UserRole;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Null;
import jakarta.validation.constraints.Size;

import java.time.Instant;

public final class AuthDtos {

    private AuthDtos() {
    }

    public record RegisterRequest(

            @NotBlank
            @Email
            @Size(max = 254)
            String email,

            @NotBlank
            @Size(min = 2, max = 150)
            String fullName,

            @NotBlank
            @Size(min = 12, max = 72)
            String password,

            @Null(message = "Role assignment is not permitted")
            String role

    ) {
    }

    public record LoginRequest(

            @NotBlank
            @Email
            @Size(max = 254)
            String email,

            @NotBlank
            @Size(max = 72)
            String password

    ) {
    }

    public record UserResponse(
            Long id,
            String email,
            String fullName,
            UserRole role,
            boolean enabled,
            Instant createdAt
    ) {
    }

    public record LoginResponse(
            String accessToken,
            String tokenType,
            long expiresIn,
            UserResponse user
    ) {
    }
}
