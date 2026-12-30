package com.taskmesh.backend.security;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.JwtClaimsSet;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtEncoder;
import org.springframework.security.oauth2.jwt.JwtEncoderParameters;
import org.springframework.security.oauth2.jwt.JwtException;
import org.springframework.security.oauth2.jwt.JwsHeader;

import javax.crypto.spec.SecretKeySpec;

import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JwtAccessTokenLifetimeTest {

    private JwtEncoder encoder;
    private JwtDecoder decoder;

    @BeforeEach
    void configureSigningKey() {

        byte[] bytes = new byte[32];

        new SecureRandom().nextBytes(bytes);

        var key = new SecretKeySpec(
                bytes,
                "HmacSHA256"
        );

        var configuration = new JwtConfig();

        encoder = configuration.jwtEncoder(key);
        decoder = configuration.jwtDecoder(key);
    }

    private String token(Duration lifetime) {

        Instant issued = Instant.now()
                .minusSeconds(10);

        var claims = JwtClaimsSet.builder()
                .issuer(JwtConfig.ISSUER)
                .subject("1")
                .audience(List.of(JwtConfig.AUDIENCE))
                .issuedAt(issued)
                .notBefore(issued)
                .expiresAt(issued.plus(lifetime))
                .id(UUID.randomUUID().toString())
                .claim("token_type", "access")
                .claim("role", "VIEWER")
                .build();

        var header = JwsHeader
                .with(MacAlgorithm.HS256)
                .type("JWT")
                .build();

        return encoder.encode(
                JwtEncoderParameters.from(header, claims)
        ).getTokenValue();
    }

    @Test
    void acceptsTokenWithinMaximumLifetime() {

        var jwt = decoder.decode(
                token(Duration.ofMinutes(30))
        );

        assertEquals("1", jwt.getSubject());
    }

    @Test
    void acceptsTokenAtMaximumLifetime() {

        var jwt = decoder.decode(
                token(JwtConfig.ACCESS_TOKEN_TTL)
        );

        assertEquals("1", jwt.getSubject());
    }

    @Test
    void rejectsTokenExceedingMaximumLifetime() {

        String accessToken = token(
                JwtConfig.ACCESS_TOKEN_TTL.plusSeconds(1)
        );

        assertThrows(
                JwtException.class,
                () -> decoder.decode(accessToken)
        );
    }

    @Test
    void rejectsLongLivedSignedAccessToken() {

        String accessToken = token(
                Duration.ofDays(30)
        );

        assertThrows(
                JwtException.class,
                () -> decoder.decode(accessToken)
        );
    }
}
