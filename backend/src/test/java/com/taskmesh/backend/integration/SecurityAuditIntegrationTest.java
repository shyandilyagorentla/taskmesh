package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.security.JwtService;
import com.taskmesh.common.domain.UserRole;

import jakarta.persistence.EntityManager;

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

@SpringBootTest(properties = {
        "taskmesh.security.rate-limit.login-account-limit=2"
})
@ActiveProfiles("test")
@Transactional
class SecurityAuditIntegrationTest {

    private static final String PASSWORD =
            "TaskMesh-Audit-Test-2026!";

    @Autowired
    private WebApplicationContext applicationContext;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private EntityManager entityManager;

    @Autowired
    private AppUserRepository userRepository;

    @Autowired
    private JwtService jwtService;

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

    private String randomEmail() {

        return UUID.randomUUID() + "@taskmesh.test";
    }

    private ResultActions register(
            String email
    ) throws Exception {

        return mockMvc.perform(
                post("/api/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(
                                """
                                {
                                    "email": "%s",
                                    "fullName": "Audit Test User",
                                    "password": "%s"
                                }
                                """.formatted(email, PASSWORD)
                        )
        );
    }

    private ResultActions login(
            String email,
            String password
    ) throws Exception {

        return mockMvc.perform(
                post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(
                                """
                                {
                                    "email": "%s",
                                    "password": "%s"
                                }
                                """.formatted(email, password)
                        )
        );
    }

    private long countAudit(
            String action,
            String outcome,
            int status
    ) {

        entityManager.flush();

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE action = ?
                  AND outcome = ?
                  AND metadata ->> 'httpStatus' = ?
                """,
                Long.class,
                action,
                outcome,
                Integer.toString(status)
        );
    }

    private AppUser createUser(
            UserRole role
    ) {

        AppUser user = new AppUser();

        user.setEmail(randomEmail());
        user.setFullName("Administrator Audit Test");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(role);
        user.setEnabled(true);

        return userRepository.saveAndFlush(user);
    }

    @Test
    void shouldAuditSuccessfulRegistration()
            throws Exception {

        long before = countAudit(
                "AUTH_REGISTER", "SUCCESS", 201
        );

        register(randomEmail())
                .andExpect(status().isCreated());

        assertEquals(
                before + 1,
                countAudit("AUTH_REGISTER", "SUCCESS", 201)
        );
    }

    @Test
    void shouldAuditSuccessfulLogin()
            throws Exception {

        String email = randomEmail();

        register(email)
                .andExpect(status().isCreated());

        long before = countAudit(
                "AUTH_LOGIN", "SUCCESS", 200
        );

        login(email, PASSWORD)
                .andExpect(status().isOk());

        assertEquals(
                before + 1,
                countAudit("AUTH_LOGIN", "SUCCESS", 200)
        );

        Long actorId = jdbcTemplate.queryForObject(
                """
                SELECT actor_user_id
                FROM audit_logs
                WHERE action = 'AUTH_LOGIN'
                  AND outcome = 'SUCCESS'
                ORDER BY id DESC
                LIMIT 1
                """,
                Long.class
        );

        assertEquals(
                userRepository.findByEmail(email)
                        .orElseThrow()
                        .getId(),
                actorId
        );
    }

    @Test
    void shouldAuditRejectedLogin()
            throws Exception {

        long before = countAudit(
                "AUTH_LOGIN", "DENIED", 401
        );

        login(randomEmail(), "Incorrect-Password!")
                .andExpect(status().isUnauthorized());

        assertEquals(
                before + 1,
                countAudit("AUTH_LOGIN", "DENIED", 401)
        );
    }

    @Test
    void shouldAuditDuplicateRegistration()
            throws Exception {

        String email = randomEmail();

        register(email)
                .andExpect(status().isCreated());

        long before = countAudit(
                "AUTH_REGISTER", "FAILURE", 409
        );

        register(email)
                .andExpect(status().isConflict());

        assertEquals(
                before + 1,
                countAudit("AUTH_REGISTER", "FAILURE", 409)
        );
    }

    @Test
    void shouldAuditRateLimitedAuthentication()
            throws Exception {

        String email = randomEmail();

        long before = countAudit(
                "AUTH_LOGIN", "DENIED", 429
        );

        login(email, "Incorrect-Password!")
                .andExpect(status().isUnauthorized());

        login(email, "Incorrect-Password!")
                .andExpect(status().isUnauthorized());

        login(email, "Incorrect-Password!")
                .andExpect(status().isTooManyRequests());

        assertEquals(
                before + 1,
                countAudit("AUTH_LOGIN", "DENIED", 429)
        );
    }

    @Test
    void shouldRecordAdministratorAccessChanges()
            throws Exception {

        AppUser admin = createUser(UserRole.ADMIN);
        AppUser viewer = createUser(UserRole.VIEWER);

        String token = jwtService
                .issueAccessToken(admin)
                .getTokenValue();

        mockMvc.perform(
                put(
                        "/api/admin/users/{id}/access",
                        viewer.getId()
                )
                        .header(
                                "Authorization",
                                "Bearer " + token
                        )
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(
                                """
                                {
                                    "role": "OPERATOR",
                                    "enabled": true,
                                    "expectedVersion": %d
                                }
                                """.formatted(viewer.getVersion())
                        )
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.role").value("OPERATOR"));

        entityManager.flush();

        Long count = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE action = 'USER_ACCESS_UPDATED'
                  AND outcome = 'SUCCESS'
                  AND actor_user_id = ?
                  AND resource_id = ?
                  AND previous_state ->> 'role' = 'VIEWER'
                  AND new_state ->> 'role' = 'OPERATOR'
                """,
                Long.class,
                admin.getId(),
                viewer.getId().toString()
        );

        assertEquals(1L, count);
    }

    @Test
    void shouldNeverPersistAuthenticationSecrets()
            throws Exception {

        String email = randomEmail();

        register(email)
                .andExpect(status().isCreated());

        String response = login(email, PASSWORD)
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();

        String token = com.jayway.jsonpath.JsonPath.read(
                response,
                "$.accessToken"
        );

        AppUser user = userRepository
                .findByEmail(email)
                .orElseThrow();

        entityManager.flush();

        var entries = jdbcTemplate.queryForList(
                """
                SELECT to_jsonb(a)::text
                FROM audit_logs a
                WHERE actor_user_id = ?
                """,
                String.class,
                user.getId()
        );

        assertEquals(2, entries.size());

        for (String entry : entries) {

            assertFalse(entry.contains(PASSWORD));
            assertFalse(entry.contains(token));
            assertFalse(entry.contains(user.getPasswordHash()));
            assertFalse(entry.contains(email));
            assertFalse(entry.contains("passwordHash"));
            assertFalse(entry.contains("accessToken"));
        }
    }
}
