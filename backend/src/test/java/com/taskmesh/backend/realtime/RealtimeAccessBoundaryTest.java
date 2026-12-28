package com.taskmesh.backend.realtime;

import com.taskmesh.backend.security.JwtAccountAuthenticationConverter;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.messaging.Message;
import org.springframework.messaging.simp.SimpMessageHeaderAccessor;
import org.springframework.messaging.simp.SimpMessageType;
import org.springframework.messaging.simp.stomp.StompCommand;
import org.springframework.messaging.simp.stomp.StompHeaderAccessor;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.messaging.support.MessageHeaderAccessor;

import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketSession;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class RealtimeAccessBoundaryTest {

    private JwtDecoder decoder;
    private JwtAccountAuthenticationConverter converter;

    private Jwt jwt;
    private RealtimeAccess access;

    @BeforeEach
    void prepare() {
        decoder = mock(JwtDecoder.class);

        converter = mock(
                JwtAccountAuthenticationConverter.class
        );

        jwt = Jwt.withTokenValue("test-token")
                .header("alg", "HS256")
                .subject("2")
                .issuedAt(Instant.now().minusSeconds(60))
                .expiresAt(Instant.now().plusSeconds(3600))
                .build();

        when(decoder.decode("test-token")).thenReturn(jwt);

        when(converter.convert(jwt))
                .thenReturn(authentication("ADMIN"));

        access = new RealtimeAccess(decoder, converter);
    }

    private JwtAuthenticationToken authentication(String role) {
        return new JwtAuthenticationToken(
                jwt,
                List.of(new SimpleGrantedAuthority("ROLE_" + role))
        );
    }

    private Message<byte[]> frame(
            StompCommand command,
            String sessionId,
            String destination,
            String subscriptionId,
            String... authorizations
    ) {
        var headers = StompHeaderAccessor.create(command);

        headers.setSessionId(sessionId);

        if (destination != null) {
            headers.setDestination(destination);
        }

        if (subscriptionId != null) {
            headers.setSubscriptionId(subscriptionId);
        }

        for (String authorization : authorizations) {
            headers.addNativeHeader(
                    "Authorization", authorization
            );
        }

        headers.setLeaveMutable(true);

        return MessageBuilder.createMessage(
                new byte[0],
                headers.getMessageHeaders()
        );
    }

    private Message<byte[]> connectFrame(String id) {
        return frame(
                StompCommand.CONNECT,
                id, null, null,
                "Bearer test-token"
        );
    }

    private Message<byte[]> subscription(String id) {
        return frame(
                StompCommand.SUBSCRIBE,
                id,
                RealtimeAccess.DESTINATION,
                RealtimeAccess.SUBSCRIPTION
        );
    }

    private Message<byte[]> outbound(
            String id,
            String destination
    ) {
        var headers = SimpMessageHeaderAccessor.create(
                SimpMessageType.MESSAGE
        );

        headers.setSessionId(id);
        headers.setDestination(destination);
        headers.setLeaveMutable(true);

        return MessageBuilder.createMessage(
                new byte[0],
                headers.getMessageHeaders()
        );
    }

    private void authenticate(String id) {
        access.inbound(connectFrame(id));
    }

    private void subscribe(String id) {
        authenticate(id);
        access.inbound(subscription(id));
    }

    private WebSocketSession transport(String id) {
        WebSocketSession socket = mock(WebSocketSession.class);

        when(socket.getId()).thenReturn(id);

        return socket;
    }

    @Test
    void shouldRejectSubscriptionBeforeAuthentication() {
        assertThrows(
                AccessDeniedException.class,
                () -> access.inbound(subscription("unknown"))
        );

        assertEquals(0, access.activeSubscribers());
    }

    @Test
    void shouldRejectDuplicateAuthorizationHeaders() {
        var message = frame(
                StompCommand.CONNECT,
                "duplicate", null, null,
                "Bearer test-token",
                "Bearer another-token"
        );

        assertThrows(
                AccessDeniedException.class,
                () -> access.inbound(message)
        );

        verifyNoInteractions(decoder);
    }

    @Test
    void shouldRemoveAuthorizationHeaderAfterAuthentication() {
        var message = connectFrame("authenticated");

        access.inbound(message);

        var headers = MessageHeaderAccessor.getAccessor(
                message, StompHeaderAccessor.class
        );

        assertNotNull(headers);
        assertNull(headers.getNativeHeader("Authorization"));
        assertNotNull(headers.getUser());
    }

    @Test
    void shouldRejectUnexpectedSubscriptionIdentity() {
        authenticate("client");

        var message = frame(
                StompCommand.SUBSCRIBE,
                "client",
                RealtimeAccess.DESTINATION,
                "unapproved-subscription"
        );

        assertThrows(
                AccessDeniedException.class,
                () -> access.inbound(message)
        );

        assertEquals(0, access.activeSubscribers());
    }

    @Test
    void shouldRejectDuplicateSubscription() {
        subscribe("client");

        assertThrows(
                AccessDeniedException.class,
                () -> access.inbound(subscription("client"))
        );

        assertEquals(1, access.activeSubscribers());
    }

    @Test
    void shouldStopOutboundDeliveryAfterUnsubscribe() {
        subscribe("client");

        var notification = outbound(
                "client", RealtimeAccess.DESTINATION
        );

        assertSame(
                notification,
                access.outbound(notification)
        );

        access.inbound(frame(
                StompCommand.UNSUBSCRIBE,
                "client", null,
                RealtimeAccess.SUBSCRIPTION
        ));

        assertNull(access.outbound(notification));
        assertEquals(0, access.activeSubscribers());

        access.inbound(subscription("client"));

        assertSame(
                notification,
                access.outbound(notification)
        );
    }

    @Test
    void shouldIsolateDisconnectedAndAuthenticatedSessions() {
        subscribe("first");
        subscribe("second");

        access.inbound(frame(
                StompCommand.DISCONNECT,
                "first", null, null
        ));

        assertNull(
                access.outbound(outbound(
                        "first", RealtimeAccess.DESTINATION
                ))
        );

        assertNotNull(
                access.outbound(outbound(
                        "second", RealtimeAccess.DESTINATION
                ))
        );

        assertNull(
                access.outbound(outbound(
                        "second", "/topic/unapproved"
                ))
        );

        assertEquals(1, access.activeSubscribers());
    }

    @Test
    void shouldSuppressNotificationsAfterAdministratorDemotion() {
        subscribe("client");

        when(converter.convert(jwt))
                .thenReturn(authentication("VIEWER"));

        var notification = outbound(
                "client", RealtimeAccess.DESTINATION
        );

        assertNull(access.outbound(notification));
        assertEquals(0, access.activeSubscribers());

        assertThrows(
                AccessDeniedException.class,
                () -> access.inbound(subscription("client"))
        );
    }

    @Test
    void shouldBoundTransportSessionsAndReleaseCapacity() {
        WebSocketSession first = transport("transport-0");

        assertTrue(access.registerTransport(first));

        assertFalse(access.registerTransport(first));

        for (int index = 1;
             index < RealtimeAccess.MAX_SESSIONS;
             index++) {

            assertTrue(
                    access.registerTransport(
                            transport("transport-" + index)
                    )
            );
        }

        WebSocketSession overflow = transport("overflow");

        assertFalse(access.registerTransport(overflow));

        access.forgetTransport(first);

        assertTrue(access.registerTransport(overflow));
    }

    @Test
    void shouldRemoveAuthorizationBeforeClosingRejectedTransport()
            throws Exception {

        WebSocketSession socket = transport("client");

        when(socket.isOpen()).thenReturn(true);

        assertTrue(access.registerTransport(socket));

        subscribe("client");

        assertTrue(
                access.closeRejectedSession(
                        subscription("client")
                )
        );

        verify(socket).close(CloseStatus.POLICY_VIOLATION);

        assertEquals(0, access.activeSubscribers());

        assertNull(
                access.outbound(outbound(
                        "client", RealtimeAccess.DESTINATION
                ))
        );
    }
}
