package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.security.*;
import com.taskmesh.common.domain.UserRole;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.*;
import org.springframework.security.oauth2.server.resource.InvalidBearerTokenException;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.context.WebApplicationContext;

import javax.crypto.spec.SecretKeySpec;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class JwtAuthenticationIntegrationTest {

    @Autowired
    private JwtService jwtService;

    @Autowired
    private JwtEncoder jwtEncoder;

    @Autowired
    private JwtDecoder jwtDecoder;

    @Autowired
    private JwtAccountAuthenticationConverter converter;

    @Autowired
    private AppUserRepository userRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private WebApplicationContext applicationContext;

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

    private AppUser createUser() {

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName("JWT Test User");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(UserRole.OPERATOR);

        return userRepository.saveAndFlush(user);
    }

    private String encode(
            JwtEncoder encoder,
            String issuer,
            String audience,
            Instant issuedAt,
            Instant expiresAt
    ) {

        JwtClaimsSet.Builder claims =
                JwtClaimsSet.builder()
                        .issuer(issuer)
                        .subject("1")
                        .audience(List.of(audience))
                        .issuedAt(issuedAt)
                        .notBefore(issuedAt)
                        .id(UUID.randomUUID().toString())
                        .claim("token_type", "access");

        if (expiresAt != null) {
            claims.expiresAt(expiresAt);
        }

        return encoder.encode(
                JwtEncoderParameters.from(
                        JwsHeader
                                .with(MacAlgorithm.HS256)
                                .type("JWT")
                                .build(),
                        claims.build()
                )
        ).getTokenValue();
    }

    @Test
    void shouldIssueAndDecodeValidAccessToken() {

        AppUser user = createUser();

        Jwt issued = jwtService.issueAccessToken(user);

        Jwt decoded = jwtDecoder.decode(
                issued.getTokenValue()
        );

        assertEquals(
                user.getId().toString(),
                decoded.getSubject()
        );

        assertEquals(
                JwtConfig.ISSUER,
                decoded.getClaimAsString("iss")
        );

        assertTrue(
                decoded.getAudience()
                        .contains(JwtConfig.AUDIENCE)
        );

        assertEquals(
                "access",
                decoded.getClaimAsString("token_type")
        );

        assertEquals(
                "OPERATOR",
                decoded.getClaimAsString("role")
        );

        assertEquals(
                decoded.getIssuedAt().plusSeconds(3600),
                decoded.getExpiresAt()
        );

        assertNotNull(decoded.getId());
        assertNull(decoded.getClaim("password"));
        assertNull(decoded.getClaim("passwordHash"));
    }

    @Test
    void shouldRejectExpiredToken() {

        Instant now = Instant.now();

        String token = encode(
                jwtEncoder,
                JwtConfig.ISSUER,
                JwtConfig.AUDIENCE,
                now.minusSeconds(7200),
                now.minusSeconds(3600)
        );

        assertThrows(
                JwtException.class,
                () -> jwtDecoder.decode(token)
        );
    }

    @Test
    void shouldRejectTamperedSignature() {

        String token = jwtService
                .issueAccessToken(createUser())
                .getTokenValue();

        String[] parts = token.split("\\.");

        char original = parts[2].charAt(0);

        parts[2] = (original == 'A' ? "B" : "A")
                + parts[2].substring(1);

        String tampered = String.join(".", parts);

        assertThrows(
                JwtException.class,
                () -> jwtDecoder.decode(tampered)
        );
    }

    @Test
    void shouldRejectTokenSignedWithDifferentKey() {

        byte[] wrongKey = new byte[32];

        new java.security.SecureRandom()
                .nextBytes(wrongKey);

        JwtEncoder wrongEncoder =
                NimbusJwtEncoder
                        .withSecretKey(
                                new SecretKeySpec(
                                        wrongKey,
                                        "HmacSHA256"
                                )
                        )
                        .algorithm(MacAlgorithm.HS256)
                        .build();

        Instant now = Instant.now();

        String token = encode(
                wrongEncoder,
                JwtConfig.ISSUER,
                JwtConfig.AUDIENCE,
                now.minusSeconds(5),
                now.plusSeconds(300)
        );

        assertThrows(
                JwtException.class,
                () -> jwtDecoder.decode(token)
        );
    }

    @Test
    void shouldRejectIncorrectIssuer() {

        Instant now = Instant.now();

        String token = encode(
                jwtEncoder,
                "incorrect-issuer",
                JwtConfig.AUDIENCE,
                now.minusSeconds(5),
                now.plusSeconds(300)
        );

        assertThrows(
                JwtException.class,
                () -> jwtDecoder.decode(token)
        );
    }

    @Test
    void shouldRejectIncorrectAudience() {

        Instant now = Instant.now();

        String token = encode(
                jwtEncoder,
                JwtConfig.ISSUER,
                "incorrect-audience",
                now.minusSeconds(5),
                now.plusSeconds(300)
        );

        assertThrows(
                JwtException.class,
                () -> jwtDecoder.decode(token)
        );
    }

    @Test
    void shouldRejectMissingExpiration() {

        String token = encode(
                jwtEncoder,
                JwtConfig.ISSUER,
                JwtConfig.AUDIENCE,
                Instant.now().minusSeconds(5),
                null
        );

        assertThrows(
                JwtException.class,
                () -> jwtDecoder.decode(token)
        );
    }

    @Test
    void shouldUseCurrentDatabaseRole() {

        AppUser user = createUser();

        Jwt issued = jwtService.issueAccessToken(user);

        user.setRole(UserRole.VIEWER);
        userRepository.saveAndFlush(user);

        Jwt decoded = jwtDecoder.decode(
                issued.getTokenValue()
        );

        var authentication = converter.convert(decoded);

        assertEquals(
                "OPERATOR",
                decoded.getClaimAsString("role")
        );

        assertTrue(
                authentication.getAuthorities()
                        .stream()
                        .anyMatch(authority ->
                                authority.getAuthority()
                                        .equals("ROLE_VIEWER")
                        )
        );

        assertFalse(
                authentication.getAuthorities()
                        .stream()
                        .anyMatch(authority ->
                                authority.getAuthority()
                                        .equals("ROLE_OPERATOR")
                        )
        );
    }

    @Test
    void shouldRejectDisabledAccount() {

        AppUser user = createUser();

        Jwt issued = jwtService.issueAccessToken(user);

        user.setEnabled(false);
        userRepository.saveAndFlush(user);

        Jwt decoded = jwtDecoder.decode(
                issued.getTokenValue()
        );

        assertThrows(
                InvalidBearerTokenException.class,
                () -> converter.convert(decoded)
        );
    }

    @Test
    void shouldRejectDeletedAccount() {

        AppUser user = createUser();

        Jwt issued = jwtService.issueAccessToken(user);

        userRepository.delete(user);
        userRepository.flush();

        Jwt decoded = jwtDecoder.decode(
                issued.getTokenValue()
        );

        assertThrows(
                InvalidBearerTokenException.class,
                () -> converter.convert(decoded)
        );
    }

    @Test
    void shouldAuthenticateBearerTokenBeforeAuthorization()
            throws Exception {

        String token = jwtService
                .issueAccessToken(createUser())
                .getTokenValue();

        mockMvc.perform(
                get("/api/security-probe-denied")
        ).andExpect(status().isUnauthorized());

        mockMvc.perform(
                get("/api/security-probe-denied")
                        .header(
                                "Authorization",
                                "Bearer " + token
                        )
        ).andExpect(status().isForbidden());
    }

    @Test
    void shouldRejectMalformedBearerToken()
            throws Exception {

        mockMvc.perform(
                get("/api/system/info")
                        .header(
                                "Authorization",
                                "Bearer invalid-token"
                        )
        ).andExpect(status().isUnauthorized());
    }

    private String encodeBoundaryClaims(
            String tokenType,
            boolean includeNotBefore,
            Instant issuedAt
    ) {
        Instant now = Instant.now();

        var claims = JwtClaimsSet.builder()
                .issuer(JwtConfig.ISSUER)
                .subject("1")
                .audience(List.of(JwtConfig.AUDIENCE))
                .issuedAt(issuedAt)
                .expiresAt(now.plusSeconds(600))
                .id(UUID.randomUUID().toString())
                .claim("token_type", tokenType);

        if (includeNotBefore) {
            claims.notBefore(now.minusSeconds(30));
        }

        return jwtEncoder.encode(
                JwtEncoderParameters.from(
                        JwsHeader.with(MacAlgorithm.HS256)
                                .type("JWT")
                                .build(),
                        claims.build()
                )
        ).getTokenValue();
    }

    @Test
    void shouldRejectSignedTokenWithoutNotBeforeClaim() {
        String token = encodeBoundaryClaims(
                "access",
                false,
                Instant.now().minusSeconds(60)
        );

        assertThrows(
                JwtException.class,
                () -> jwtDecoder.decode(token)
        );
    }

    @Test
    void shouldRejectSignedTokenWithIncorrectPurpose() {
        String token = encodeBoundaryClaims(
                "refresh",
                true,
                Instant.now().minusSeconds(60)
        );

        assertThrows(
                JwtException.class,
                () -> jwtDecoder.decode(token)
        );
    }

    @Test
    void shouldRejectFutureIssuedAtDespiteValidNotBefore() {
        String token = encodeBoundaryClaims(
                "access",
                true,
                Instant.now().plusSeconds(120)
        );

        assertThrows(
                JwtException.class,
                () -> jwtDecoder.decode(token)
        );
    }
}
