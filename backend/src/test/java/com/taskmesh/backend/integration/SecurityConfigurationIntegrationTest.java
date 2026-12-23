package com.taskmesh.backend.integration;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.core.userdetails.UsernameNotFoundException;

import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.web.context.WebApplicationContext;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.user;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@ActiveProfiles("test")
class SecurityConfigurationIntegrationTest {

    @Autowired
    private WebApplicationContext applicationContext;

    @Autowired
    private PasswordEncoder passwordEncoder;

    @Autowired
    private UserDetailsService userDetailsService;

    private MockMvc mockMvc;

    @BeforeEach
    void configureMockMvc() {

        mockMvc = MockMvcBuilders
                .webAppContextSetup(applicationContext)
                .apply(springSecurity())
                .build();
    }

    @Test
    void shouldAllowPublicSystemInformation()
            throws Exception {

        mockMvc.perform(
                get("/api/system/info")
        )
        .andExpect(status().isOk());
    }

    @Test
    void shouldAllowPublicInfrastructureHealth()
            throws Exception {

        mockMvc.perform(
                get("/api/system/infrastructure")
        )
        .andExpect(status().isOk());
    }

    @Test
    void shouldAllowPublicActuatorHealth()
            throws Exception {

        mockMvc.perform(
                get("/actuator/health")
        )
        .andExpect(status().isOk());
    }

    @Test
    void shouldRejectUnauthenticatedProtectedRequest()
            throws Exception {

        mockMvc.perform(
                get("/api/security-probe-denied")
        )
        .andExpect(status().isUnauthorized());
    }

    @Test
    void shouldRejectNonGetRequestToPublicEndpoint()
            throws Exception {

        mockMvc.perform(
                post("/api/system/info")
        )
        .andExpect(status().isUnauthorized());
    }

    @Test
    void shouldDenyUnconfiguredEndpointEvenWhenAuthenticated()
            throws Exception {

        mockMvc.perform(
                get("/api/security-probe-denied")
                        .with(
                                user("test@taskmesh.test")
                                        .roles("VIEWER")
                        )
        )
        .andExpect(status().isForbidden());
    }

    @Test
    void shouldEncodePasswordsUsingBCrypt() {

        assertInstanceOf(
                BCryptPasswordEncoder.class,
                passwordEncoder
        );

        String rawPassword =
                "TaskMesh-Test-Password-2026!";

        String firstHash =
                passwordEncoder.encode(rawPassword);

        String secondHash =
                passwordEncoder.encode(rawPassword);

        assertNotEquals(rawPassword, firstHash);

        assertNotEquals(firstHash, secondHash);

        assertTrue(
                firstHash.matches(
                        "\\$2[aby]\\$12\\$.*"
                )
        );

        assertTrue(
                passwordEncoder.matches(
                        rawPassword,
                        firstHash
                )
        );

        assertFalse(
                passwordEncoder.matches(
                        "incorrect-password",
                        firstHash
                )
        );
    }

    @Test
    void shouldRejectUnknownUserIdentity() {

        String email =
                UUID.randomUUID() + "@taskmesh.test";

        assertThrows(
                UsernameNotFoundException.class,
                () -> userDetailsService
                        .loadUserByUsername(email)
        );
    }
}
