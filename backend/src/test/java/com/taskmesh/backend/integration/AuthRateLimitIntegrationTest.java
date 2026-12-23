package com.taskmesh.backend.integration;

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

import java.util.Locale;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest(properties = {
        "taskmesh.security.rate-limit.login-ip-limit=3",
        "taskmesh.security.rate-limit.login-account-limit=2",
        "taskmesh.security.rate-limit.registration-ip-limit=2"
})
@ActiveProfiles("test")
@Transactional
class AuthRateLimitIntegrationTest {

    @Autowired
    private WebApplicationContext applicationContext;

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

    private ResultActions login(
            String ip,
            String email
    ) throws Exception {

        return login(ip, email, "198.51.100.100");
    }

    private ResultActions login(
            String ip,
            String email,
            String forwardedIp
    ) throws Exception {

        return mockMvc.perform(
                post("/api/auth/login")
                        .with(request -> {
                            request.setRemoteAddr(ip);
                            return request;
                        })
                        .header(
                                "X-Forwarded-For",
                                forwardedIp
                        )
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(
                                """
                                {
                                    "email": "%s",
                                    "password": "Incorrect-Password!"
                                }
                                """.formatted(email)
                        )
        );
    }

    private ResultActions register(
            String ip
    ) throws Exception {

        return mockMvc.perform(
                post("/api/auth/register")
                        .with(request -> {
                            request.setRemoteAddr(ip);
                            return request;
                        })
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(
                                """
                                {
                                    "email": "%s",
                                    "fullName": "Rate Limit Test",
                                    "password": "TaskMesh-Test-2026!"
                                }
                                """.formatted(randomEmail())
                        )
        );
    }

    @Test
    void shouldLimitRepeatedLoginAttemptsForAccount()
            throws Exception {

        String ip = "192.0.2.11";
        String email = randomEmail();

        login(ip, email)
                .andExpect(status().isUnauthorized());

        login(ip, email)
                .andExpect(status().isUnauthorized());

        login(ip, email)
                .andExpect(status().isTooManyRequests())
                .andExpect(header().exists("Retry-After"))
                .andExpect(jsonPath("$.status").value(429))
                .andExpect(jsonPath("$.retryAfterSeconds").isNumber());
    }

    @Test
    void shouldNormalizeEmailForRateLimit()
            throws Exception {

        String ip = "192.0.2.12";
        String email = randomEmail();

        login(ip, email)
                .andExpect(status().isUnauthorized());

        login(ip, email.toUpperCase(Locale.ROOT))
                .andExpect(status().isUnauthorized());

        login(ip, email)
                .andExpect(status().isTooManyRequests());
    }

    @Test
    void shouldLimitTotalLoginAttemptsPerIp()
            throws Exception {

        String ip = "192.0.2.13";

        for (int attempt = 0; attempt < 3; attempt++) {

            login(ip, randomEmail())
                    .andExpect(status().isUnauthorized());
        }

        login(ip, randomEmail())
                .andExpect(status().isTooManyRequests());
    }

    @Test
    void shouldMaintainSeparateIpCounters()
            throws Exception {

        String email = randomEmail();

        login("192.0.2.14", email)
                .andExpect(status().isUnauthorized());

        login("192.0.2.14", email)
                .andExpect(status().isUnauthorized());

        login("192.0.2.14", email)
                .andExpect(status().isTooManyRequests());

        login("192.0.2.15", email)
                .andExpect(status().isUnauthorized());
    }

    @Test
    void shouldLimitRegistrationAttempts()
            throws Exception {

        String ip = "192.0.2.16";

        register(ip)
                .andExpect(status().isCreated());

        register(ip)
                .andExpect(status().isCreated());

        register(ip)
                .andExpect(status().isTooManyRequests())
                .andExpect(header().exists("Retry-After"));
    }

    @Test
    void shouldNotTrustUnverifiedForwardedIpHeaders()
            throws Exception {

        String ip = "192.0.2.17";
        String email = randomEmail();

        login(ip, email, "198.51.100.1")
                .andExpect(status().isUnauthorized());

        login(ip, email, "198.51.100.2")
                .andExpect(status().isUnauthorized());

        login(ip, email, "198.51.100.3")
                .andExpect(status().isTooManyRequests());
    }
}
