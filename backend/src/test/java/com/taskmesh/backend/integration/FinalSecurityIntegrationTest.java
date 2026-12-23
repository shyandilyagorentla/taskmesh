package com.taskmesh.backend.integration;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.security.SecurityAuditService;

import jakarta.servlet.ServletException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.web.context.WebApplicationContext;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
class FinalSecurityIntegrationTest {

    @Autowired
    private WebApplicationContext applicationContext;

    @Autowired
    private AppUserRepository userRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @MockitoBean
    private SecurityAuditService auditService;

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

    @Test
    void shouldRollbackRegistrationWhenAuditPersistenceFails()
            throws Exception {

        String email =
                UUID.randomUUID() + "@taskmesh.test";

        doThrow(
                new IllegalStateException(
                        "Simulated audit write failure"
                )
        ).when(auditService).recordAuthentication(
                eq("AUTH_REGISTER"),
                anyLong(),
                eq(201),
                anyString()
        );

        try {

            try {

                mockMvc.perform(
                        post("/api/auth/register")
                                .contentType(
                                        MediaType.APPLICATION_JSON
                                )
                                .content(
                                        """
                                        {
                                            "email": "%s",
                                            "fullName": "Rollback Test",
                                            "password": "TaskMesh-Test-2026!"
                                        }
                                        """.formatted(email)
                                )
                ).andExpect(status().is5xxServerError());

            } catch (ServletException exception) {

                assertNotNull(exception.getCause());

                assertEquals(
                        "Simulated audit write failure",
                        exception.getCause().getMessage()
                );
            }

            verify(auditService).recordAuthentication(
                    eq("AUTH_REGISTER"),
                    anyLong(),
                    eq(201),
                    anyString()
            );

            assertFalse(
                    userRepository.existsByEmail(email),
                    "Account must be rolled back"
            );

        } finally {

            jdbcTemplate.update(
                    "DELETE FROM app_users WHERE email = ?",
                    email
            );
        }
    }

    @Test
    void shouldReturnSecurityHeadersWithoutSessionCookie()
            throws Exception {

        mockMvc.perform(
                get("/api/system/info")
        )
                .andExpect(status().isOk())
                .andExpect(header().string(
                        "X-Content-Type-Options",
                        "nosniff"
                ))
                .andExpect(header().string(
                        "X-Frame-Options",
                        "DENY"
                ))
                .andExpect(header().doesNotExist(
                        "Set-Cookie"
                ))
                .andExpect(header().exists(
                        "Cache-Control"
                ));
    }

    @Test
    void shouldRejectUnsupportedAuthenticationMethod()
            throws Exception {

        mockMvc.perform(
                get("/api/auth/register")
        ).andExpect(status().isUnauthorized());

        mockMvc.perform(
                get("/api/auth/login")
        ).andExpect(status().isUnauthorized());
    }
}
