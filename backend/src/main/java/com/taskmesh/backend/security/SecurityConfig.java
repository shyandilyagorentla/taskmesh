package com.taskmesh.backend.security;

import com.taskmesh.backend.repository.AppUserRepository;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;

import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;

import org.springframework.security.config.http.SessionCreationPolicy;

import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.core.userdetails.UsernameNotFoundException;

import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;

import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.HttpStatusEntryPoint;

import java.util.Locale;

@Configuration
@EnableWebSecurity
@EnableMethodSecurity
public class SecurityConfig {

    @Bean
    public PasswordEncoder passwordEncoder() {

        return new BCryptPasswordEncoder(12);
    }

    @Bean
    public UserDetailsService userDetailsService(
            AppUserRepository userRepository
    ) {

        return username -> {

            if (username == null || username.isBlank()) {

                throw new UsernameNotFoundException(
                        "User not found"
                );
            }

            String normalizedEmail =
                    username.trim()
                            .toLowerCase(Locale.ROOT);

            var user = userRepository
                    .findByEmailAndEnabledTrue(
                            normalizedEmail
                    )
                    .orElseThrow(
                            () -> new UsernameNotFoundException(
                                    "User not found"
                            )
                    );

            return User
                    .withUsername(user.getEmail())
                    .password(user.getPasswordHash())
                    .roles(user.getRole().name())
                    .build();
        };
    }

    @Bean
    public SecurityFilterChain securityFilterChain(
            HttpSecurity http,
            JwtAccountAuthenticationConverter jwtConverter,
            PrivilegedDenialAuditService denialAudits
    ) throws Exception {

        http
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

                .oauth2ResourceServer(oauth2 ->
                        oauth2.jwt(jwt ->
                                jwt.jwtAuthenticationConverter(
                                        jwtConverter
                                )
                        )
                )

                .addFilterAfter(
                        new PrivilegedDenialAuditFilter(
                                denialAudits
                        ),
                        org.springframework.security.oauth2
                                .server.resource.web.authentication
                                .BearerTokenAuthenticationFilter.class
                )

                .authorizeHttpRequests(authorize ->
                        authorize

                                .requestMatchers(
                                        HttpMethod.GET,
                                        "/ws/operations",
                                        "/actuator/health",
                                        "/actuator/health/**",
                                        "/api/system/info",
                                        "/api/system/infrastructure"
                                )
                                .permitAll()

                                .requestMatchers(
                                        HttpMethod.POST,
                                        "/api/auth/register",
                                        "/api/auth/login"
                                )
                                .permitAll()

                                .requestMatchers(
                                        HttpMethod.GET,
                                        "/api/users/me"
                                )
                                .authenticated()

                                .requestMatchers(
                                        HttpMethod.GET,
                                        "/api/admin/workers",
                                        "/api/admin/workers/*"
                                )
                                .hasRole("ADMIN")

                                .requestMatchers(
                                        HttpMethod.POST,
                                        "/api/admin/workers/*/drain"
                                )
                                .hasRole("ADMIN")

                                .requestMatchers(
                                        HttpMethod.GET,
                                        "/api/admin/users",
                                        "/api/admin/users/*",
                                        "/api/admin/audit-logs",
                                        "/api/admin/audit-logs/*"
                                )
                                .hasRole("ADMIN")

                                .requestMatchers(
                                        HttpMethod.PUT,
                                        "/api/admin/users/*/access"
                                )
                                .hasRole("ADMIN")

                                .requestMatchers(
                                        HttpMethod.POST,
                                        "/api/jobs"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR"
                                )

                                .requestMatchers(
                                        HttpMethod.GET,
                                        "/api/jobs",
                                        "/api/jobs/*"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR", "VIEWER"
                                )

                                .requestMatchers(
                                        HttpMethod.PUT,
                                        "/api/jobs/*"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR"
                                )

                                .requestMatchers(
                                        HttpMethod.POST,
                                        "/api/jobs/*/activate",
                                        "/api/jobs/*/pause",
                                        "/api/jobs/*/resume",
                                        "/api/jobs/*/archive"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR"
                                )

                                .requestMatchers(
                                        HttpMethod.GET,
                                        "/api/jobs/*/schedules",
                                        "/api/schedules/*"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR", "VIEWER"
                                )

                                .requestMatchers(
                                        HttpMethod.POST,
                                        "/api/jobs/*/schedules",
                                        "/api/schedules/*/pause",
                                        "/api/schedules/*/resume",
                                        "/api/schedules/*/cancel"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR"
                                )

                                .requestMatchers(
                                        HttpMethod.PUT,
                                        "/api/schedules/*"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR"
                                )

                                .requestMatchers(
                                        HttpMethod.GET,
                                        "/api/jobs/*/executions",
                                        "/api/executions/*",
                                        "/api/executions/*/logs"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR", "VIEWER"
                                )

                                .requestMatchers(
                                        HttpMethod.POST,
                                        "/api/admin/jobs/*/executions/cancel"
                                )
                                .hasRole("ADMIN")

                                .requestMatchers(
                                        HttpMethod.POST,
                                        "/api/jobs/*/executions",
                                        "/api/executions/*/cancel",
                                        "/api/executions/*/retry"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR"
                                )

                                .requestMatchers(
                                        HttpMethod.GET,
                                        "/api/dead-letters",
                                        "/api/dead-letters/*"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR", "VIEWER"
                                )

                                .requestMatchers(
                                        HttpMethod.POST,
                                        "/api/dead-letters/*/replay"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR"
                                )

                                .requestMatchers(
                                        HttpMethod.POST,
                                        "/api/dependencies"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR"
                                )

                                .requestMatchers(
                                        HttpMethod.PUT,
                                        "/api/dependencies/*"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR"
                                )

                                .requestMatchers(
                                        HttpMethod.GET,
                                        "/api/dependencies/*",
                                        "/api/jobs/*/dependencies"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR", "VIEWER"
                                )

                                .requestMatchers(
                                        HttpMethod.POST,
                                        "/api/workflows"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR"
                                )

                                .requestMatchers(
                                        HttpMethod.GET,
                                        "/api/workflows",
                                        "/api/workflows/*",
                                        "/api/workflows/*/graph"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR", "VIEWER"
                                )

                                .requestMatchers(
                                        HttpMethod.POST,
                                        "/api/workflows/*/cancel"
                                )
                                .hasAnyRole(
                                        "ADMIN", "OPERATOR"
                                )

                                .requestMatchers(
                                        HttpMethod.GET,
                                        "/api/admin/analytics",
                                        "/actuator/prometheus",
                                        "/actuator/metrics",
                                        "/actuator/metrics/**"
                                )
                                .hasRole("ADMIN")

                                .anyRequest()
                                .denyAll()
                );

        return http.build();
    }
}
