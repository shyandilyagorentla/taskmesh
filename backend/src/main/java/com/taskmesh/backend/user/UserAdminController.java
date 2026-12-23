package com.taskmesh.backend.user;

import com.taskmesh.common.domain.UserRole;

import jakarta.validation.Valid;

import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;

import org.springframework.web.bind.annotation.*;

import static com.taskmesh.backend.user.UserAdminDtos.*;

@RestController
@RequestMapping("/api/admin/users")
public class UserAdminController {

    private final UserAdminService userAdminService;

    public UserAdminController(
            UserAdminService userAdminService
    ) {

        this.userAdminService = userAdminService;
    }

    @GetMapping
    public UserPageResponse listUsers(
            @RequestParam(required = false)
            UserRole role,

            @RequestParam(required = false)
            Boolean enabled,

            @RequestParam(defaultValue = "0")
            int page,

            @RequestParam(defaultValue = "20")
            int size
    ) {

        return userAdminService.listUsers(
                role,
                enabled,
                page,
                size
        );
    }

    @GetMapping("/{userId}")
    public UserDetailsResponse getUser(
            @PathVariable Long userId
    ) {

        return userAdminService.getUser(userId);
    }

    @PutMapping("/{userId}/access")
    public UserDetailsResponse updateAccess(
            @AuthenticationPrincipal Jwt jwt,

            @PathVariable Long userId,

            @Valid @RequestBody
            UpdateAccessRequest request
    ) {

        return userAdminService.updateAccess(
                Long.valueOf(jwt.getSubject()),
                userId,
                request
        );
    }
}
