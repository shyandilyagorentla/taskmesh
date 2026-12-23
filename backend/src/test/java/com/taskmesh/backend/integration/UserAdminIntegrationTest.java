package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.security.JwtService;
import com.taskmesh.common.domain.UserRole;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.context.WebApplicationContext;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class UserAdminIntegrationTest {

    @Autowired
    private WebApplicationContext applicationContext;

    @Autowired
    private AppUserRepository userRepository;

    @Autowired
    private JwtService jwtService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private MockMvc mockMvc;

    @BeforeEach
    void setup() {

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        mockMvc = MockMvcBuilders
                .webAppContextSetup(applicationContext)
                .apply(springSecurity())
                .build();
    }

    private AppUser createUser(UserRole role) {

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName("Administration Test User");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(role);
        user.setEnabled(true);

        return userRepository.saveAndFlush(user);
    }

    private String token(AppUser user) {

        return jwtService
                .issueAccessToken(user)
                .getTokenValue();
    }

    private ResultActions updateAccess(
            String token,
            Long userId,
            UserRole role,
            boolean enabled,
            long version
    ) throws Exception {

        return mockMvc.perform(
                put("/api/admin/users/{id}/access", userId)
                        .header(
                                "Authorization",
                                "Bearer " + token
                        )
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(
                                """
                                {
                                    "role": "%s",
                                    "enabled": %s,
                                    "expectedVersion": %d
                                }
                                """.formatted(
                                        role.name(),
                                        enabled,
                                        version
                                )
                        )
        );
    }

    @Test
    void shouldAllowAdministratorToListAndFilterUsers()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);
        AppUser viewer = createUser(UserRole.VIEWER);

        mockMvc.perform(
                get("/api/admin/users")
                        .param("role", "VIEWER")
                        .param("enabled", "true")
                        .param("page", "0")
                        .param("size", "20")
                        .header(
                                "Authorization",
                                "Bearer " + token(admin)
                        )
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content").isArray())
                .andExpect(jsonPath("$.content[0].email")
                        .value(viewer.getEmail()))
                .andExpect(jsonPath("$.content[0].role")
                        .value("VIEWER"))
                .andExpect(jsonPath("$.content[0].passwordHash")
                        .doesNotExist())
                .andExpect(jsonPath("$.totalElements").value(1));
    }

    @Test
    void shouldAllowAdministratorToRetrieveUser()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);
        AppUser viewer = createUser(UserRole.VIEWER);

        mockMvc.perform(
                get("/api/admin/users/{id}", viewer.getId())
                        .header(
                                "Authorization",
                                "Bearer " + token(admin)
                        )
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.email")
                        .value(viewer.getEmail()))
                .andExpect(jsonPath("$.role").value("VIEWER"))
                .andExpect(jsonPath("$.enabled").value(true))
                .andExpect(jsonPath("$.version").value(0))
                .andExpect(jsonPath("$.passwordHash").doesNotExist());
    }

    @Test
    void shouldAllowAdministratorToPromoteViewer()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);
        AppUser viewer = createUser(UserRole.VIEWER);

        updateAccess(
                token(admin),
                viewer.getId(),
                UserRole.OPERATOR,
                true,
                viewer.getVersion()
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.role").value("OPERATOR"))
                .andExpect(jsonPath("$.version").value(1));

        AppUser updated = userRepository
                .findById(viewer.getId())
                .orElseThrow();

        assertEquals(
                UserRole.OPERATOR,
                updated.getRole()
        );
    }

    @Test
    void shouldRejectExistingTokenAfterAccountDisabled()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);
        AppUser operator = createUser(UserRole.OPERATOR);

        String oldToken = token(operator);

        updateAccess(
                token(admin),
                operator.getId(),
                UserRole.OPERATOR,
                false,
                operator.getVersion()
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.enabled").value(false));

        mockMvc.perform(
                get("/api/users/me")
                        .header(
                                "Authorization",
                                "Bearer " + oldToken
                        )
        ).andExpect(status().isUnauthorized());
    }

    @Test
    void shouldAllowAdministratorToEnableAccount()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);
        AppUser viewer = createUser(UserRole.VIEWER);

        viewer.setEnabled(false);
        userRepository.saveAndFlush(viewer);

        updateAccess(
                token(admin),
                viewer.getId(),
                UserRole.VIEWER,
                true,
                viewer.getVersion()
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.enabled").value(true));

        assertTrue(
                userRepository.findById(viewer.getId())
                        .orElseThrow()
                        .isEnabled()
        );
    }

    @Test
    void shouldRejectViewerAccessToUserList()
            throws Exception {

        AppUser viewer = createUser(UserRole.VIEWER);

        mockMvc.perform(
                get("/api/admin/users")
                        .header(
                                "Authorization",
                                "Bearer " + token(viewer)
                        )
        ).andExpect(status().isForbidden());
    }

    @Test
    void shouldRejectOperatorAccessToUserList()
            throws Exception {

        AppUser operator = createUser(UserRole.OPERATOR);

        mockMvc.perform(
                get("/api/admin/users")
                        .header(
                                "Authorization",
                                "Bearer " + token(operator)
                        )
        ).andExpect(status().isForbidden());
    }

    @Test
    void shouldPreventViewerPrivilegeEscalation()
            throws Exception {

        AppUser viewer = createUser(UserRole.VIEWER);

        updateAccess(
                token(viewer),
                viewer.getId(),
                UserRole.ADMIN,
                true,
                viewer.getVersion()
        ).andExpect(status().isForbidden());

        assertEquals(
                UserRole.VIEWER,
                userRepository.findById(viewer.getId())
                        .orElseThrow()
                        .getRole()
        );
    }

    @Test
    void shouldRejectUnauthenticatedAdministrationRequest()
            throws Exception {

        mockMvc.perform(
                get("/api/admin/users")
        ).andExpect(status().isUnauthorized());
    }

    @Test
    void shouldPreventAdministratorSelfDemotion()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);

        updateAccess(
                token(admin),
                admin.getId(),
                UserRole.VIEWER,
                true,
                admin.getVersion()
        ).andExpect(status().isConflict());

        assertEquals(
                UserRole.ADMIN,
                userRepository.findById(admin.getId())
                        .orElseThrow()
                        .getRole()
        );
    }

    @Test
    void shouldRejectStaleAccountVersion()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);
        AppUser viewer = createUser(UserRole.VIEWER);

        updateAccess(
                token(admin),
                viewer.getId(),
                UserRole.OPERATOR,
                true,
                viewer.getVersion() + 1
        ).andExpect(status().isConflict());

        assertEquals(
                UserRole.VIEWER,
                userRepository.findById(viewer.getId())
                        .orElseThrow()
                        .getRole()
        );
    }

    @Test
    void shouldRejectAccessUpdateForUnknownAccount()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);

        updateAccess(
                token(admin),
                Long.MAX_VALUE,
                UserRole.OPERATOR,
                true,
                0
        ).andExpect(status().isNotFound());
    }
}
