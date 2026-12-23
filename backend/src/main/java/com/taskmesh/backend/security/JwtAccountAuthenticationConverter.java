package com.taskmesh.backend.security;

import com.taskmesh.backend.repository.AppUserRepository;

import org.springframework.core.convert.converter.Converter;

import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;

import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.InvalidBearerTokenException;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class JwtAccountAuthenticationConverter
        implements Converter<Jwt, AbstractAuthenticationToken> {

    private final AppUserRepository userRepository;

    public JwtAccountAuthenticationConverter(
            AppUserRepository userRepository
    ) {

        this.userRepository = userRepository;
    }

    @Override
    public AbstractAuthenticationToken convert(Jwt jwt) {

        Long userId;

        try {

            userId = Long.parseLong(jwt.getSubject());

            if (userId <= 0) {
                throw new NumberFormatException();
            }

        } catch (NumberFormatException exception) {

            throw new InvalidBearerTokenException(
                    "Invalid token subject"
            );
        }

        var user = userRepository
                .findById(userId)
                .filter(account -> account.isEnabled())
                .orElseThrow(
                        () -> new InvalidBearerTokenException(
                                "Account is unavailable"
                        )
                );

        var authorities = List.of(
                new SimpleGrantedAuthority(
                        "ROLE_" + user.getRole().name()
                )
        );

        return new JwtAuthenticationToken(
                jwt,
                authorities,
                user.getId().toString()
        );
    }
}
