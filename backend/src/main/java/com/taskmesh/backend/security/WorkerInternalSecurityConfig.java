package com.taskmesh.backend.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;

import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;

import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.AnonymousAuthenticationFilter;
import org.springframework.security.web.authentication.HttpStatusEntryPoint;

import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

@Configuration(proxyBeanMethods = false)
public class WorkerInternalSecurityConfig {

    public static final String WORKER_ID_HEADER =
            "X-TaskMesh-Worker-Id";

    public static final String WORKER_SECRET_HEADER =
            "X-TaskMesh-Worker-Secret";

    private static final String ID_PATTERN =
            "[A-Za-z0-9][A-Za-z0-9._-]{0,99}";

    private static final String SECRET_PATTERN =
            "[a-f0-9]{64}";

    @Bean
    @Order(1)
    public SecurityFilterChain workerSecurityFilterChain(
            HttpSecurity http,
            @Value("${taskmesh.worker.registration.credentials:}")
            String configuredCredentials
    ) throws Exception {

        Map<String, String> credentials =
                parseCredentials(configuredCredentials);

        http
                .securityMatcher("/api/internal/**")
                .csrf(AbstractHttpConfigurer::disable)
                .formLogin(AbstractHttpConfigurer::disable)
                .httpBasic(AbstractHttpConfigurer::disable)
                .logout(AbstractHttpConfigurer::disable)
                .requestCache(AbstractHttpConfigurer::disable)

                .sessionManagement(session ->
                        session.sessionCreationPolicy(
                                SessionCreationPolicy.STATELESS
                        )
                )

                .exceptionHandling(exceptions ->
                        exceptions.authenticationEntryPoint(
                                new HttpStatusEntryPoint(
                                        HttpStatus.UNAUTHORIZED
                                )
                        )
                )

                .addFilterBefore(
                        new WorkerAuthenticationFilter(credentials),
                        AnonymousAuthenticationFilter.class
                )

                .authorizeHttpRequests(authorize ->
                        authorize
                                .requestMatchers(
                                        HttpMethod.POST,
                                        "/api/internal/workers/register",
                                        "/api/internal/workers/ready",
                                        "/api/internal/workers/offline",
                                        "/api/internal/workers/replace",
                                        "/api/internal/workers/assignments/receipt",
                                        "/api/internal/workers/assignments/claim-next",
                                        "/api/internal/workers/results/receipt",
                                        "/api/internal/workers/logs/receipt",
                                        "/api/internal/workers/heartbeat",
                                        "/api/internal/workers/cancellations/poll"
                                )
                                .hasRole("WORKER")
                                .anyRequest()
                                .denyAll()
                );

        return http.build();
    }

    private static Map<String, String> parseCredentials(
            String configured
    ) {

        if (configured == null || configured.isBlank()) {
            return Map.of();
        }

        Map<String, String> credentials = new HashMap<>();

        var usedSecrets = new HashSet<String>();

        for (String entry : configured.split(",", -1)) {

            String[] parts = entry.trim().split(":", -1);

            if (parts.length != 2
                    || !parts[0].matches(ID_PATTERN)
                    || !parts[1].matches(SECRET_PATTERN)
                    || credentials.containsKey(parts[0])
                    || !usedSecrets.add(parts[1])) {

                throw new IllegalStateException(
                        "Invalid internal worker credential configuration"
                );
            }

            credentials.put(parts[0], parts[1]);
        }

        return Map.copyOf(credentials);
    }

    private static final class WorkerAuthenticationFilter
            extends OncePerRequestFilter {

        private final Map<String, String> credentials;

        private WorkerAuthenticationFilter(
                Map<String, String> credentials
        ) {
            this.credentials = credentials;
        }

        @Override
        protected void doFilterInternal(
                HttpServletRequest request,
                HttpServletResponse response,
                FilterChain filterChain
        ) throws ServletException, IOException {

            String workerId = singleHeader(
                    request,
                    WORKER_ID_HEADER
            );

            String secret = singleHeader(
                    request,
                    WORKER_SECRET_HEADER
            );

            if (workerId == null
                    || secret == null
                    || !workerId.matches(ID_PATTERN)
                    || !secret.matches(SECRET_PATTERN)) {

                reject(response);
                return;
            }

            String expected = credentials.get(workerId);

            if (expected == null
                    || !MessageDigest.isEqual(
                            expected.getBytes(
                                    StandardCharsets.US_ASCII
                            ),
                            secret.getBytes(
                                    StandardCharsets.US_ASCII
                            )
                    )) {

                reject(response);
                return;
            }

            var authentication =
                    UsernamePasswordAuthenticationToken
                            .authenticated(
                                    workerId,
                                    null,
                                    List.of(
                                            new SimpleGrantedAuthority(
                                                    "ROLE_WORKER"
                                            )
                                    )
                            );

            var context =
                    SecurityContextHolder.createEmptyContext();

            context.setAuthentication(authentication);

            SecurityContextHolder.setContext(context);

            filterChain.doFilter(request, response);
        }

        private static String singleHeader(
                HttpServletRequest request,
                String name
        ) {

            var values = Collections.list(
                    request.getHeaders(name)
            );

            return values.size() == 1
                    ? values.getFirst()
                    : null;
        }

        private static void reject(
                HttpServletResponse response
        ) {

            SecurityContextHolder.clearContext();

            response.setStatus(
                    HttpServletResponse.SC_UNAUTHORIZED
            );
        }
    }
}
