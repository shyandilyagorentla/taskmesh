package com.taskmesh.backend.user;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.common.domain.UserRole;
import com.taskmesh.backend.security.SecurityAuditService;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityNotFoundException;
import jakarta.persistence.LockModeType;
import jakarta.persistence.PersistenceContext;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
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

    @PersistenceContext
    private EntityManager entityManager;

    public UserAdminService(
            AppUserRepository userRepository,
            JdbcTemplate jdbcTemplate,
            SecurityAuditService auditService
    ) {

        this.userRepository = userRepository;
        this.jdbcTemplate = jdbcTemplate;
        this.auditService = auditService;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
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

        long actorId = requireCurrentAdministratorForRead();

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

        UserPageResponse response = new UserPageResponse(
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

        auditService.recordAccountRead(
                actorId,
                null,
                users.getNumberOfElements()
        );

        return response;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public UserDetailsResponse getUser(
            Long userId
    ) {

        long actorId = requireCurrentAdministratorForRead();

        AppUser target = findUser(userId);

        UserDetailsResponse response = toResponse(target);

        auditService.recordAccountRead(
                actorId,
                target.getId(),
                1
        );

        return response;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public UserDetailsResponse updateAccess(
            Long actorId,
            Long targetId,
            UpdateAccessRequest request
    ) {

        /*
         * Never trust a caller-supplied actor identity
         * without binding it to the authenticated JWT.
         */
        requireAuthenticatedActor(actorId);

        if (targetId == null
                || targetId <= 0
                || request == null
                || request.role() == null
                || request.enabled() == null
                || request.expectedVersion() == null
                || request.expectedVersion() < 0) {

            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Invalid account access request"
            );
        }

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
                .orElseThrow(
                        UserAdminService::administratorRequired
                );

        try {

            entityManager.refresh(
                    actor,
                    LockModeType.PESSIMISTIC_READ
            );

        } catch (EntityNotFoundException exception) {

            throw administratorRequired();
        }

        if (!actor.isEnabled()
                || actor.getRole() != UserRole.ADMIN) {

            throw administratorRequired();
        }

        AppUser target = findUser(targetId);

        try {

            entityManager.refresh(
                    target,
                    LockModeType.PESSIMISTIC_WRITE
            );

        } catch (EntityNotFoundException exception) {

            throw new ResponseStatusException(
                    HttpStatus.NOT_FOUND,
                    "User not found"
            );
        }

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


    /**
     * Revalidate the authenticated administrator using
     * current database state rather than cached entity
     * state or an earlier JWT authority decision.
     *
     * The shared account-row lock serializes this
     * authorization decision with account access changes.
     */
    private long requireCurrentAdministratorForRead() {

        var authentication =
                SecurityContextHolder.getContext()
                        .getAuthentication();

        if (!(authentication
                instanceof JwtAuthenticationToken jwt)

                || !jwt.isAuthenticated()) {

            throw administratorRequired();
        }

        final long actorId;

        try {

            actorId = Long.parseLong(
                    jwt.getToken().getSubject()
            );

        } catch (NumberFormatException exception) {

            throw administratorRequired();
        }

        if (actorId <= 0) {

            throw administratorRequired();
        }

        var roles = jdbcTemplate.query(
                """
                SELECT role, enabled
                FROM app_users
                WHERE id = ?
                FOR SHARE
                """,

                (rs, rowNumber) ->
                        rs.getBoolean("enabled")

                        && "ADMIN".equals(
                                rs.getString("role")
                        ),

                actorId
        );

        if (roles.size() != 1

                || !Boolean.TRUE.equals(roles.getFirst())) {

            throw administratorRequired();
        }

        return actorId;
    }

    private static void requireAuthenticatedActor(
            Long actorId
    ) {

        var authentication =
                SecurityContextHolder.getContext()
                        .getAuthentication();

        if (!(authentication
                instanceof JwtAuthenticationToken jwt)
                || !jwt.isAuthenticated()) {

            throw administratorRequired();
        }

        final long authenticatedId;

        try {

            authenticatedId = Long.parseLong(
                    jwt.getToken().getSubject()
            );

        } catch (NumberFormatException exception) {

            throw administratorRequired();
        }

        if (authenticatedId <= 0
                || actorId == null
                || authenticatedId != actorId.longValue()) {

            throw administratorRequired();
        }
    }

    private static ResponseStatusException
            administratorRequired() {

        return new ResponseStatusException(
                HttpStatus.FORBIDDEN,
                "Administrator access required"
        );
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
