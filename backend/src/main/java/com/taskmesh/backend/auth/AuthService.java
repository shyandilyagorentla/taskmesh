package com.taskmesh.backend.auth;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.security.JwtService;
import com.taskmesh.common.domain.UserRole;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;

import org.springframework.security.crypto.password.PasswordEncoder;

import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;
import java.util.UUID;

import static com.taskmesh.backend.auth.AuthDtos.*;

@Service
public class AuthService {

    private final AppUserRepository userRepository;

    private final PasswordEncoder passwordEncoder;

    private final JwtService jwtService;

    private final String dummyPasswordHash;

    public AuthService(
            AppUserRepository userRepository,
            PasswordEncoder passwordEncoder,
            JwtService jwtService
    ) {

        this.userRepository = userRepository;
        this.passwordEncoder = passwordEncoder;
        this.jwtService = jwtService;

        this.dummyPasswordHash =
                passwordEncoder.encode(
                        UUID.randomUUID().toString()
                );
    }

    public UserResponse register(
            RegisterRequest request
    ) {

        String email = normalizeEmail(request.email());

        validatePassword(request.password());

        if (request.role() != null) {

            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Role assignment is not permitted"
            );
        }

        if (userRepository.existsByEmail(email)) {
            throw duplicateAccount();
        }

        AppUser user = new AppUser();

        user.setEmail(email);

        user.setFullName(
                request.fullName().trim()
        );

        user.setPasswordHash(
                passwordEncoder.encode(
                        request.password()
                )
        );

        user.setRole(UserRole.VIEWER);
        user.setEnabled(true);

        try {

            user = userRepository.saveAndFlush(user);

        } catch (DataIntegrityViolationException exception) {

            Throwable cause = exception;

            while (cause != null) {

                if (cause instanceof java.sql.SQLException sql
                        && "23505".equals(sql.getSQLState())) {

                    throw duplicateAccount();
                }

                cause = cause.getCause();
            }

            throw exception;
        }

        return toResponse(user);
    }

    public LoginResponse login(
            LoginRequest request
    ) {

        String email = normalizeEmail(request.email());

        validatePassword(request.password());

        AppUser user = userRepository
                .findByEmailAndEnabledTrue(email)
                .orElse(null);

        String passwordHash = user == null
                ? dummyPasswordHash
                : user.getPasswordHash();

        boolean passwordMatches =
                passwordEncoder.matches(
                        request.password(),
                        passwordHash
                );

        if (user == null || !passwordMatches) {

            throw new ResponseStatusException(
                    HttpStatus.UNAUTHORIZED,
                    "Invalid email or password"
            );
        }

        var token = jwtService.issueAccessToken(user);

        long expiresIn = Duration.between(
                token.getIssuedAt(),
                token.getExpiresAt()
        ).toSeconds();

        return new LoginResponse(
                token.getTokenValue(),
                "Bearer",
                expiresIn,
                toResponse(user)
        );
    }

    public UserResponse getCurrentUser(
            Long userId
    ) {

        return userRepository
                .findById(userId)
                .filter(AppUser::isEnabled)
                .map(AuthService::toResponse)
                .orElseThrow(
                        () -> new ResponseStatusException(
                                HttpStatus.UNAUTHORIZED,
                                "Account is unavailable"
                        )
                );
    }

    private static String normalizeEmail(
            String email
    ) {

        return email.trim()
                .toLowerCase(Locale.ROOT);
    }

    private static void validatePassword(
            String password
    ) {

        if (password.getBytes(StandardCharsets.UTF_8).length > 72
                || password.indexOf('\0') >= 0) {

            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Password is incompatible with BCrypt limits"
            );
        }
    }

    private static ResponseStatusException duplicateAccount() {

        return new ResponseStatusException(
                HttpStatus.CONFLICT,
                "An account with this email already exists"
        );
    }

    private static UserResponse toResponse(
            AppUser user
    ) {

        return new UserResponse(
                user.getId(),
                user.getEmail(),
                user.getFullName(),
                user.getRole(),
                user.isEnabled(),
                user.getCreatedAt()
        );
    }
}
