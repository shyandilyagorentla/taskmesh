package com.taskmesh.backend.repository;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.common.domain.UserRole;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface AppUserRepository
        extends JpaRepository<AppUser, Long> {

    Optional<AppUser> findByEmail(String email);

    Optional<AppUser> findByEmailAndEnabledTrue(
            String email
    );

    boolean existsByEmail(String email);

    Page<AppUser> findByRole(
            UserRole role,
            Pageable pageable
    );

    Page<AppUser> findByEnabled(
            boolean enabled,
            Pageable pageable
    );

    Page<AppUser> findByRoleAndEnabled(
            UserRole role,
            boolean enabled,
            Pageable pageable
    );

    Page<AppUser>
    findByFullNameContainingIgnoreCaseOrEmailContainingIgnoreCase(
            String fullName,
            String email,
            Pageable pageable
    );

    long countByRole(UserRole role);

    long countByEnabled(boolean enabled);

    long countByRoleAndEnabled(
            UserRole role,
            boolean enabled
    );
}
