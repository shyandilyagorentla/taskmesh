package com.taskmesh.backend.security;

import com.taskmesh.backend.entity.AppUser;

import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.*;

import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class JwtService {

    private final JwtEncoder jwtEncoder;

    public JwtService(JwtEncoder jwtEncoder) {
        this.jwtEncoder = jwtEncoder;
    }

    public Jwt issueAccessToken(AppUser user) {

        if (user == null
                || user.getId() == null
                || !user.isEnabled()) {

            throw new IllegalArgumentException(
                    "An enabled persisted user is required"
            );
        }

        Instant now = Instant.now();

        JwtClaimsSet claims = JwtClaimsSet.builder()
                .issuer(JwtConfig.ISSUER)
                .subject(user.getId().toString())
                .audience(List.of(JwtConfig.AUDIENCE))
                .issuedAt(now)
                .notBefore(now)
                .expiresAt(
                        now.plus(JwtConfig.ACCESS_TOKEN_TTL)
                )
                .id(UUID.randomUUID().toString())
                .claim("token_type", "access")
                .claim("role", user.getRole().name())
                .build();

        JwsHeader header = JwsHeader
                .with(MacAlgorithm.HS256)
                .type("JWT")
                .build();

        return jwtEncoder.encode(
                JwtEncoderParameters.from(header, claims)
        );
    }
}
