package com.taskmesh.backend.realtime;

import com.taskmesh.backend.security.JwtAccountAuthenticationConverter;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.event.EventListener;
import org.springframework.messaging.Message;
import org.springframework.messaging.simp.SimpMessageHeaderAccessor;
import org.springframework.messaging.simp.SimpMessageType;
import org.springframework.messaging.simp.stomp.StompCommand;
import org.springframework.messaging.simp.stomp.StompHeaderAccessor;
import org.springframework.messaging.support.MessageHeaderAccessor;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.messaging.SessionDisconnectEvent;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.CloseStatus;

import java.io.IOException;

import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
@ConditionalOnProperty(
        name = "taskmesh.realtime.enabled",
        havingValue = "true",
        matchIfMissing = true
)
public final class RealtimeAccess {

    public static final String DESTINATION =
            "/topic/operations";

    static final String SUBSCRIPTION = "operations";

    static final int MAX_SESSIONS = 64;

    private record Session(
            Jwt jwt,
            AtomicBoolean subscribed
    ) {}

    private final JwtDecoder decoder;

    private final JwtAccountAuthenticationConverter converter;

    private final ConcurrentHashMap<String, Session> sessions =
            new ConcurrentHashMap<>();

    private final ConcurrentHashMap<String, WebSocketSession>
            transports = new ConcurrentHashMap<>();

    boolean registerTransport(WebSocketSession socket) {

        synchronized (transports) {

            if (transports.size() >= MAX_SESSIONS) {
                return false;
            }

            return transports.putIfAbsent(
                    socket.getId(),
                    socket
            ) == null;
        }
    }

    void forgetTransport(WebSocketSession socket) {

        transports.remove(
                socket.getId(),
                socket
        );

        sessions.remove(socket.getId());
    }

    boolean closeRejectedSession(Message<?> message) {

        String sessionId =
                SimpMessageHeaderAccessor.getSessionId(
                        message.getHeaders()
                );

        if (sessionId == null) {
            return false;
        }

        sessions.remove(sessionId);

        WebSocketSession socket =
                transports.get(sessionId);

        if (socket == null) {
            return false;
        }

        try {

            if (socket.isOpen()) {

                socket.close(
                        CloseStatus.POLICY_VIOLATION
                );
            }

            return true;

        } catch (IOException exception) {

            // Authentication state has already been removed.
            // No further application messages are authorized.
            return false;
        }
    }

    public RealtimeAccess(
            JwtDecoder decoder,
            JwtAccountAuthenticationConverter converter
    ) {
        this.decoder = decoder;
        this.converter = converter;
    }

    Message<?> inbound(Message<?> message) {

        var accessor = MessageHeaderAccessor.getAccessor(
                message,
                StompHeaderAccessor.class
        );

        if (accessor == null
                || accessor.getSessionId() == null) {
            throw denied();
        }

        String id = accessor.getSessionId();
        StompCommand command = accessor.getCommand();

        if (command == StompCommand.DISCONNECT) {
            sessions.remove(id);
            return message;
        }

        if (command == StompCommand.CONNECT
                || command == StompCommand.STOMP) {

            var headers = accessor.getNativeHeader(
                    "Authorization"
            );

            accessor.removeNativeHeader("Authorization");

            if (headers == null || headers.size() != 1) {
                throw denied();
            }

            String authorization = headers.getFirst();

            if (authorization == null
                    || !authorization.startsWith("Bearer ")
                    || authorization.length() > 4096) {
                throw denied();
            }

            Jwt jwt;

            try {
                jwt = decoder.decode(
                        authorization.substring(7)
                );
            } catch (RuntimeException exception) {
                throw denied();
            }

            var authentication = requireAdministrator(jwt);

            synchronized (sessions) {

                if (sessions.containsKey(id)
                        || sessions.size() >= MAX_SESSIONS) {
                    throw denied();
                }

                sessions.put(
                        id,
                        new Session(
                                jwt,
                                new AtomicBoolean()
                        )
                );
            }

            accessor.setUser(authentication);

            return message;
        }

        Session session = sessions.get(id);

        if (session == null) {
            throw denied();
        }

        if (command == null
                && accessor.getMessageType()
                        == SimpMessageType.HEARTBEAT) {
            return message;
        }

        requireAdministrator(session.jwt());

        if (command == StompCommand.SUBSCRIBE) {

            if (!DESTINATION.equals(accessor.getDestination())
                    || !SUBSCRIPTION.equals(
                            accessor.getSubscriptionId()
                    )
                    || !session.subscribed()
                            .compareAndSet(false, true)) {
                throw denied();
            }

            return message;
        }

        if (command == StompCommand.UNSUBSCRIBE
                && SUBSCRIPTION.equals(
                        accessor.getSubscriptionId()
                )) {

            session.subscribed().set(false);

            return message;
        }

        // Clients cannot publish messages, acknowledge arbitrary
        // frames or address other broker destinations.
        throw denied();
    }

    Message<?> outbound(Message<?> message) {

        if (SimpMessageHeaderAccessor.getMessageType(
                message.getHeaders()
        ) != SimpMessageType.MESSAGE) {
            return message;
        }

        String id = SimpMessageHeaderAccessor.getSessionId(
                message.getHeaders()
        );

        String destination =
                SimpMessageHeaderAccessor.getDestination(
                        message.getHeaders()
                );

        if (id == null || !DESTINATION.equals(destination)) {
            return null;
        }

        Session session = sessions.get(id);

        if (session == null || !session.subscribed().get()) {
            return null;
        }

        try {
            requireAdministrator(session.jwt());
            return message;
        } catch (RuntimeException exception) {
            session.subscribed().set(false);
            return null;
        }
    }

    private AbstractAuthenticationToken requireAdministrator(
            Jwt jwt
    ) {
        try {

            if (jwt.getExpiresAt() == null
                    || !jwt.getExpiresAt().isAfter(Instant.now())) {
                throw denied();
            }

            var auth = converter.convert(jwt);

            if (auth == null
                    || !auth.isAuthenticated()
                    || auth.getAuthorities().stream().noneMatch(
                            authority -> "ROLE_ADMIN".equals(
                                    authority.getAuthority()
                            )
                    )) {
                throw denied();
            }

            return auth;

        } catch (RuntimeException exception) {
            throw denied();
        }
    }

    int activeSubscribers() {

        return (int) sessions.values().stream()
                .filter(session -> session.subscribed().get())
                .count();
    }

    @EventListener
    public void disconnected(SessionDisconnectEvent event) {
        sessions.remove(event.getSessionId());
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException(
                "Realtime access denied"
        );
    }
}
