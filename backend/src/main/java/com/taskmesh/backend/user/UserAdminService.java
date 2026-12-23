package com.taskmesh.backend.user;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.common.domain.UserRole;
import com.taskmesh.backend.security.SecurityAuditService;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.access.prepost.PreAuthorize;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.Objects;
import java.util.Map;

import static com.taskmesh.backend.user.UserAdminDtos.*;

@Service
@PreAuthorize("hasRole('ADMIN')")
public class UserAdminService {

    private final AppUserRepository userRepository;

    private final JdbcTemplate jdbcTemplate;

    private final SecurityAuditService auditService;

    public UserAdminService(
            AppUserRepository userRepository,
            JdbcTemplate jdbcTemplate,
            SecurityAuditService auditService
    ) {

        this.userRepository = userRepository;
        this.jdbcTemplate = jdbcTemplate;
        this.auditService = auditService;
    }

    @Transactional(readOnly = true)
    public UserPageResponse listUsers(
            UserRole role,
            Boolean enabled,
            int page,
            int size
    ) {

        if (page < 0 || page > 100000
                || size < 1 || size > 100) {

            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Invalid pagination parameters"
            );
        }

        PageRequest pageable = PageRequest.of(
                page,
                size,
                Sort.by(Sort.Direction.ASC, "id")
        );

        Page<AppUser> users;

        if (role != null && enabled != null) {

            users = userRepository
                    .findByRoleAndEnabled(
                            role,
                            enabled,
                            pageable
                    );

        } else if (role != null) {

            users = userRepository.findByRole(
                    role,
                    pageable
            );

        } else if (enabled != null) {

            users = userRepository.findByEnabled(
                    enabled,
                    pageable
            );

        } else {

            users = userRepository.findAll(pageable);
        }

        return new UserPageResponse(
                users.getContent()
                        .stream()
                        .map(UserAdminService::toResponse)
                        .toList(),
                users.getNumber(),
                users.getSize(),
                users.getTotalElements(),
                users.getTotalPages(),
                users.isFirst(),
                users.isLast()
        );
    }

    @Transactional(readOnly = true)
    public UserDetailsResponse getUser(
            Long userId
    ) {

        return toResponse(findUser(userId));
    }

    @Transactional
    public UserDetailsResponse updateAccess(
            Long actorId,
            Long targetId,
            UpdateAccessRequest request
    ) {

        // Serialize account administration writes.
        // The lock is released when the transaction ends.
        jdbcTemplate.execute(
                """
                LOCK TABLE app_users
                IN SHARE ROW EXCLUSIVE MODE
                """
        );

        // Recheck the acting administrator after
        // acquiring the database lock.
        AppUser actor = userRepository
                .findById(actorId)
                .filter(AppUser::isEnabled)
                .filter(user ->
                        user.getRole() == UserRole.ADMIN
                )
                .orElseThrow(
                        () -> new ResponseStatusException(
                                HttpStatus.FORBIDDEN,
                                "Administrator access required"
                        )
                );

        AppUser target = findUser(targetId);

        if (!Objects.equals(
                target.getVersion(),
                request.expectedVersion()
        )) {

            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "Account changed; reload before updating"
            );
        }

        boolean roleChanged =
                target.getRole() != request.role();

        boolean enabledChanged =
                target.isEnabled() != request.enabled();

        // Prevent administrators from removing
        // their own administrative access.
        if (actor.getId().equals(target.getId())
                && (roleChanged || enabledChanged)) {

            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "Administrators cannot modify their own access"
            );
        }

        if (!roleChanged && !enabledChanged) {
            return toResponse(target);
        }

        Map<String, Object> previousState = Map.of(
                "role", target.getRole().name(),
                "enabled", target.isEnabled(),
                "version", target.getVersion()
        );

        target.setRole(request.role());
        target.setEnabled(request.enabled());

        AppUser updated =
                userRepository.saveAndFlush(target);

        Map<String, Object> newState = Map.of(
                "role", updated.getRole().name(),
                "enabled", updated.isEnabled(),
                "version", updated.getVersion()
        );

        auditService.recordAccessChange(
                actor.getId(),
                updated.getId(),
                previousState,
                newState
        );

        return toResponse(updated);
    }

    private AppUser findUser(Long userId) {

        return userRepository
                .findById(userId)
                .orElseThrow(
                        () -> new ResponseStatusException(
                                HttpStatus.NOT_FOUND,
                                "User not found"
                        )
                );
    }

    private static UserDetailsResponse toResponse(
            AppUser user
    ) {

        return new UserDetailsResponse(
                user.getId(),
                user.getEmail(),
                user.getFullName(),
                user.getRole(),
                user.isEnabled(),
                user.getCreatedAt(),
                user.getUpdatedAt(),
                user.getVersion()
        );
    }
}
