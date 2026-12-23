package com.taskmesh.backend.security;

import org.junit.jupiter.api.Test;

import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

class AuthRateLimiterFailureTest {

    private AuthRateLimiter limiter(
            StringRedisTemplate redis
    ) {

        return new AuthRateLimiter(
                redis,
                "taskmesh:test:failure",
                60,
                30,
                5,
                10
        );
    }

    private StringRedisTemplate unavailableRedis() {

        return mock(
                StringRedisTemplate.class,
                invocation -> {

                    throw new RedisConnectionFailureException(
                            "Simulated Redis outage"
                    );
                }
        );
    }

    @Test
    void shouldFailClosedWhenLoginRateLimiterUnavailable() {

        AuthRateLimiter limiter = limiter(
                unavailableRedis()
        );

        var exception = assertThrows(
                ResponseStatusException.class,
                () -> limiter.checkLogin(
                        "127.0.0.1",
                        "test@taskmesh.test"
                )
        );

        assertEquals(
                HttpStatus.SERVICE_UNAVAILABLE,
                exception.getStatusCode()
        );
    }

    @Test
    void shouldFailClosedWhenRegistrationRateLimiterUnavailable() {

        AuthRateLimiter limiter = limiter(
                unavailableRedis()
        );

        var exception = assertThrows(
                ResponseStatusException.class,
                () -> limiter.checkRegistration("127.0.0.1")
        );

        assertEquals(
                HttpStatus.SERVICE_UNAVAILABLE,
                exception.getStatusCode()
        );
    }

    @Test
    void shouldRejectMissingRedisScriptResult() {

        AuthRateLimiter limiter = limiter(
                mock(StringRedisTemplate.class)
        );

        var exception = assertThrows(
                ResponseStatusException.class,
                () -> limiter.checkRegistration("127.0.0.1")
        );

        assertEquals(
                HttpStatus.SERVICE_UNAVAILABLE,
                exception.getStatusCode()
        );
    }
}
