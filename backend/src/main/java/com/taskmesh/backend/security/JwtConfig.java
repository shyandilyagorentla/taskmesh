package com.taskmesh.backend.security;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;

import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.*;

import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;

import java.time.Instant;
import java.time.Duration;
import java.util.Base64;

@Configuration
public class JwtConfig {

    public static final String ISSUER = "taskmesh";

    public static final String AUDIENCE =
            "taskmesh-management-api";

    public static final Duration ACCESS_TOKEN_TTL =
            Duration.ofHours(1);

    @Bean
    public SecretKey jwtSigningKey(
            @Value("${taskmesh.security.jwt.secret}")
            String encodedSecret
    ) {

        byte[] key;

        try {
            key = Base64.getDecoder()
                    .decode(encodedSecret);
        } catch (IllegalArgumentException exception) {
            throw new IllegalStateException(
                    "JWT signing key must be valid Base64"
            );
        }

        if (key.length < 32) {
            throw new IllegalStateException(
                    "JWT signing key must contain at least 256 bits"
            );
        }

        return new SecretKeySpec(key, "HmacSHA256");
    }

    @Bean
    public JwtEncoder jwtEncoder(
            SecretKey jwtSigningKey
    ) {

        return NimbusJwtEncoder
                .withSecretKey(jwtSigningKey)
                .algorithm(MacAlgorithm.HS256)
                .build();
    }

    @Bean
    public JwtDecoder jwtDecoder(
            SecretKey jwtSigningKey
    ) {

        NimbusJwtDecoder decoder =
                NimbusJwtDecoder
                        .withSecretKey(jwtSigningKey)
                        .macAlgorithm(MacAlgorithm.HS256)
                        .build();

        OAuth2TokenValidator<Jwt> claimsValidator =
                jwt -> {

                    Instant now = Instant.now();

                    boolean valid =
                            jwt.getSubject() != null
                            && !jwt.getSubject().isBlank()
                            && jwt.getAudience() != null
                            && jwt.getAudience().contains(AUDIENCE)
                            && jwt.getIssuedAt() != null
                            && !jwt.getIssuedAt().isAfter(now)
                            && jwt.getExpiresAt() != null
                            && jwt.getExpiresAt().isAfter(now)
                            && jwt.getExpiresAt()
                                    .isAfter(jwt.getIssuedAt())
                            && !jwt.getExpiresAt().isAfter(
                                    jwt.getIssuedAt().plus(
                                            ACCESS_TOKEN_TTL
                                    )
                            )
                            && jwt.getNotBefore() != null
                            && !jwt.getNotBefore().isAfter(now)
                            && jwt.getId() != null
                            && !jwt.getId().isBlank()
                            && "access".equals(
                                    jwt.getClaimAsString("token_type")
                            );

                    if (valid) {
                        return OAuth2TokenValidatorResult.success();
                    }

                    return OAuth2TokenValidatorResult.failure(
                            new OAuth2Error(
                                    "invalid_token",
                                    "Invalid access token claims",
                                    null
                            )
                    );
                };

        decoder.setJwtValidator(
                new DelegatingOAuth2TokenValidator<>(
                        JwtValidators.createDefaultWithIssuer(
                                ISSUER
                        ),
                        new JwtTimestampValidator(Duration.ZERO),
                        claimsValidator
                )
        );

        return decoder;
    }
}
