package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.common.domain.UserRole;

import com.jayway.jsonpath.JsonPath;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.crypto.password.PasswordEncoder;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.context.WebApplicationContext;

import java.util.Locale;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class AuthApiIntegrationTest {

    private static final String PASSWORD =
            "TaskMesh-Test-2026!";

    @Autowired
    private WebApplicationContext applicationContext;

    @Autowired
    private AppUserRepository userRepository;

    @Autowired
    private PasswordEncoder passwordEncoder;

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

    private String randomEmail() {

        return UUID.randomUUID() + "@taskmesh.test";
    }

    private ResultActions register(
            String email,
            String password
    ) throws Exception {

        return mockMvc.perform(
                post("/api/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(
                                """
                                {
                                    "email": "%s",
                                    "fullName": "TaskMesh Test User",
                                    "password": "%s"
                                }
                                """.formatted(email, password)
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

    private AppUser createUser(
            boolean enabled
    ) {

        AppUser user = new AppUser();

        user.setEmail(randomEmail());
        user.setFullName("Authentication Test User");

        user.setPasswordHash(
                passwordEncoder.encode(PASSWORD)
        );

        user.setRole(UserRole.OPERATOR);
        user.setEnabled(enabled);

        return userRepository.saveAndFlush(user);
    }

    @Test
    void shouldRegisterViewerWithEncodedPassword()
            throws Exception {

        String email = randomEmail();

        register(
                email.toUpperCase(Locale.ROOT),
                PASSWORD
        )
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.email").value(email))
                .andExpect(jsonPath("$.role").value("VIEWER"))
                .andExpect(jsonPath("$.enabled").value(true))
                .andExpect(jsonPath("$.password").doesNotExist())
                .andExpect(jsonPath("$.passwordHash").doesNotExist());

        AppUser saved = userRepository
                .findByEmail(email)
                .orElseThrow();

        assertNotEquals(
                PASSWORD,
                saved.getPasswordHash()
        );

        assertTrue(
                passwordEncoder.matches(
                        PASSWORD,
                        saved.getPasswordHash()
                )
        );

        assertEquals(
                UserRole.VIEWER,
                saved.getRole()
        );
    }

    @Test
    void shouldRejectDuplicateRegistration()
            throws Exception {

        String email = randomEmail();

        register(email, PASSWORD)
                .andExpect(status().isCreated());

        register(email, PASSWORD)
                .andExpect(status().isConflict());
    }

    @Test
    void shouldRejectSelfAssignedAdministratorRole()
            throws Exception {

        String email = randomEmail();

        mockMvc.perform(
                post("/api/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(
                                """
                                {
                                    "email": "%s",
                                    "fullName": "Test User",
                                    "password": "%s",
                                    "role": "ADMIN"
                                }
                                """.formatted(email, PASSWORD)
                        )
        ).andExpect(status().isBadRequest());

        assertFalse(
                userRepository.existsByEmail(email)
        );
    }

    @Test
    void shouldRejectInvalidEmail()
            throws Exception {

        register("invalid-email", PASSWORD)
                .andExpect(status().isBadRequest());
    }

    @Test
    void shouldRejectShortRegistrationPassword()
            throws Exception {

        register(randomEmail(), "short")
                .andExpect(status().isBadRequest());
    }

    @Test
    void shouldRejectPasswordExceedingBCryptByteLimit()
            throws Exception {

        String password = "é".repeat(40);

        register(randomEmail(), password)
                .andExpect(status().isBadRequest());
    }

    @Test
    void shouldLoginAndRetrieveAuthenticatedProfile()
            throws Exception {

        AppUser user = createUser(true);

        String response = login(
                user.getEmail(),
                PASSWORD
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.accessToken").isNotEmpty())
                .andExpect(jsonPath("$.tokenType").value("Bearer"))
                .andExpect(jsonPath("$.expiresIn").value(3600))
                .andExpect(jsonPath("$.user.role").value("OPERATOR"))
                .andExpect(jsonPath("$.user.passwordHash").doesNotExist())
                .andReturn()
                .getResponse()
                .getContentAsString();

        String token = JsonPath.read(
                response,
                "$.accessToken"
        );

        mockMvc.perform(
                get("/api/users/me")
                        .header(
                                "Authorization",
                                "Bearer " + token
                        )
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.email").value(user.getEmail()))
                .andExpect(jsonPath("$.role").value("OPERATOR"))
                .andExpect(jsonPath("$.passwordHash").doesNotExist());
    }

    @Test
    void shouldRejectIncorrectPassword()
            throws Exception {

        AppUser user = createUser(true);

        login(
                user.getEmail(),
                "Incorrect-Password!"
        ).andExpect(status().isUnauthorized());
    }

    @Test
    void shouldRejectUnknownAccount()
            throws Exception {

        login(randomEmail(), PASSWORD)
                .andExpect(status().isUnauthorized());
    }

    @Test
    void shouldRejectDisabledAccount()
            throws Exception {

        AppUser user = createUser(false);

        login(user.getEmail(), PASSWORD)
                .andExpect(status().isUnauthorized());
    }

    @Test
    void shouldRejectProfileRequestWithoutToken()
            throws Exception {

        mockMvc.perform(
                get("/api/users/me")
        ).andExpect(status().isUnauthorized());
    }

    @Test
    void shouldRejectProfileRequestWithInvalidToken()
            throws Exception {

        mockMvc.perform(
                get("/api/users/me")
                        .header(
                                "Authorization",
                                "Bearer invalid-token"
                        )
        ).andExpect(status().isUnauthorized());
    }
}
