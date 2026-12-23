package com.taskmesh.backend.user;

import com.taskmesh.common.domain.UserRole;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;

import java.time.Instant;
import java.util.List;

public final class UserAdminDtos {

    private UserAdminDtos() {
    }

    public record UserDetailsResponse(
            Long id,
            String email,
            String fullName,
            UserRole role,
            boolean enabled,
            Instant createdAt,
            Instant updatedAt,
            Long version
    ) {
    }

    public record UpdateAccessRequest(

            @NotNull
            UserRole role,

            @NotNull
            Boolean enabled,

            @NotNull
            @PositiveOrZero
            Long expectedVersion

    ) {
    }

    public record UserPageResponse(
            List<UserDetailsResponse> content,
            int page,
            int size,
            long totalElements,
            int totalPages,
            boolean first,
            boolean last
    ) {
    }
}
