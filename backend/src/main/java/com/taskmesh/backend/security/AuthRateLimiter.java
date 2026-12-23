package com.taskmesh.backend.security;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;

@Service
public class AuthRateLimiter {

    private static final DefaultRedisScript<Long> RATE_SCRIPT =
            new DefaultRedisScript<>(
                    """
                    local count = redis.call('INCR', KEYS[1])
                    local ttl = redis.call('TTL', KEYS[1])

                    if count == 1 or ttl < 0 then
                        redis.call('EXPIRE', KEYS[1], ARGV[2])
                        ttl = tonumber(ARGV[2])
                    end

                    if count > tonumber(ARGV[1]) then
                        return math.max(1, ttl)
                    end

                    return 0
                    """,
                    Long.class
            );

    private final StringRedisTemplate redis;

    private final String namespace;

    private final int windowSeconds;

    private final int loginIpLimit;

    private final int loginAccountLimit;

    private final int registrationIpLimit;

    public AuthRateLimiter(
            StringRedisTemplate redis,

            @Value("${taskmesh.security.rate-limit.namespace}")
            String namespace,

            @Value("${taskmesh.security.rate-limit.window-seconds}")
            int windowSeconds,

            @Value("${taskmesh.security.rate-limit.login-ip-limit}")
            int loginIpLimit,

            @Value("${taskmesh.security.rate-limit.login-account-limit}")
            int loginAccountLimit,

            @Value("${taskmesh.security.rate-limit.registration-ip-limit}")
            int registrationIpLimit
    ) {

        if (namespace.isBlank()
                || windowSeconds < 1
                || loginIpLimit < 1
                || loginAccountLimit < 1
                || registrationIpLimit < 1) {

            throw new IllegalArgumentException(
                    "Invalid authentication rate limit configuration"
            );
        }

        this.redis = redis;
        this.namespace = namespace;
        this.windowSeconds = windowSeconds;
        this.loginIpLimit = loginIpLimit;
        this.loginAccountLimit = loginAccountLimit;
        this.registrationIpLimit = registrationIpLimit;
    }

    public void checkLogin(
            String ipAddress,
            String email
    ) {

        String normalizedEmail =
                email.trim().toLowerCase(Locale.ROOT);

        enforce(
                "login:ip",
                ipAddress,
                loginIpLimit
        );

        enforce(
                "login:account",
                ipAddress + "\0" + normalizedEmail,
                loginAccountLimit
        );
    }

    public void checkRegistration(
            String ipAddress
    ) {

        enforce(
                "registration:ip",
                ipAddress,
                registrationIpLimit
        );
    }

    private void enforce(
            String scope,
            String identifier,
            int limit
    ) {

        String key = namespace
                + ":"
                + scope
                + ":"
                + hash(identifier);

        Long retryAfter;

        try {

            retryAfter = redis.execute(
                    RATE_SCRIPT,
                    List.of(key),
                    Integer.toString(limit),
                    Integer.toString(windowSeconds)
            );

        } catch (DataAccessException exception) {

            throw unavailable();
        }

        if (retryAfter == null || retryAfter < 0) {
            throw unavailable();
        }

        if (retryAfter > 0) {

            throw new RateLimitExceededException(
                    retryAfter
            );
        }
    }

    private static String hash(String value) {

        try {

            byte[] digest = MessageDigest
                    .getInstance("SHA-256")
                    .digest(
                            value.getBytes(
                                    StandardCharsets.UTF_8
                            )
                    );

            return HexFormat.of().formatHex(digest);

        } catch (NoSuchAlgorithmException exception) {

            throw new IllegalStateException(
                    "SHA-256 unavailable",
                    exception
            );
        }
    }

    private static ResponseStatusException unavailable() {

        return new ResponseStatusException(
                HttpStatus.SERVICE_UNAVAILABLE,
                "Authentication temporarily unavailable"
        );
    }

    public static final class RateLimitExceededException
            extends RuntimeException {

        private final long retryAfterSeconds;

        public RateLimitExceededException(
                long retryAfterSeconds
        ) {

            super("Too many authentication attempts");

            this.retryAfterSeconds = retryAfterSeconds;
        }

        public long getRetryAfterSeconds() {
            return retryAfterSeconds;
        }
    }
}
