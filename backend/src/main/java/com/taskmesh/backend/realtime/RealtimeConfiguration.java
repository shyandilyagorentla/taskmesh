package com.taskmesh.backend.realtime;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.simp.config.ChannelRegistration;
import org.springframework.messaging.simp.config.MessageBrokerRegistry;
import org.springframework.messaging.support.ChannelInterceptor;
import org.springframework.security.access.AccessDeniedException;

import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.WebSocketHandlerDecorator;
import org.springframework.web.socket.config.annotation.EnableWebSocketMessageBroker;
import org.springframework.web.socket.config.annotation.StompEndpointRegistry;
import org.springframework.web.socket.config.annotation.WebSocketMessageBrokerConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketTransportRegistration;

@Configuration
@EnableWebSocketMessageBroker
@ConditionalOnProperty(
        name = "taskmesh.realtime.enabled",
        havingValue = "true",
        matchIfMissing = true
)
public class RealtimeConfiguration
        implements WebSocketMessageBrokerConfigurer {

    private final RealtimeAccess access;

    public RealtimeConfiguration(RealtimeAccess access) {
        this.access = access;
    }

    @Override
    public void registerStompEndpoints(
            StompEndpointRegistry registry
    ) {
        registry.setPreserveReceiveOrder(true);

        registry.addEndpoint("/ws/operations")
                .setAllowedOrigins(
                        "http://127.0.0.1:5183",
                        "http://localhost:5183",
                        "http://127.0.0.1:4183",
                        "http://localhost:4183",
                        "http://127.0.0.1:8093",
                        "http://localhost:8093"
                );
    }

    @Override
    public void configureMessageBroker(
            MessageBrokerRegistry registry
    ) {
        registry.enableSimpleBroker("/topic");
        registry.setApplicationDestinationPrefixes("/app");
        registry.setPreservePublishOrder(true);
    }

    @Override
    public void configureWebSocketTransport(
            WebSocketTransportRegistration transport
    ) {
        transport.setMessageSizeLimit(8192);
        transport.setSendBufferSizeLimit(65536);
        transport.setSendTimeLimit(10000);
        transport.setTimeToFirstMessage(10000);

        transport.addDecoratorFactory(
                handler -> new WebSocketHandlerDecorator(handler) {

                    @Override
                    public void afterConnectionEstablished(
                            WebSocketSession session
                    ) throws Exception {

                        if (!access.registerTransport(session)) {

                            session.close(
                                    CloseStatus.POLICY_VIOLATION
                            );

                            return;
                        }

                        try {

                            super.afterConnectionEstablished(
                                    session
                            );

                        } catch (Exception exception) {

                            access.forgetTransport(session);

                            throw exception;
                        }
                    }

                    @Override
                    public void afterConnectionClosed(
                            WebSocketSession session,
                            CloseStatus closeStatus
                    ) throws Exception {

                        access.forgetTransport(session);

                        super.afterConnectionClosed(
                                session,
                                closeStatus
                        );
                    }
                }
        );
    }

    @Override
    public void configureClientInboundChannel(
            ChannelRegistration registration
    ) {
        registration.taskExecutor()
                .corePoolSize(2)
                .maxPoolSize(4)
                .queueCapacity(128);

        registration.interceptors(
                new ChannelInterceptor() {
                    @Override
                    public Message<?> preSend(
                            Message<?> message,
                            MessageChannel channel
                    ) {
                        try {

                            return access.inbound(message);

                        } catch (AccessDeniedException denied) {

                            if (access.closeRejectedSession(message)) {

                                // The rejected frame must never reach
                                // the broker or an application handler.
                                return null;
                            }

                            throw denied;
                        }
                    }
                }
        );
    }

    @Override
    public void configureClientOutboundChannel(
            ChannelRegistration registration
    ) {
        registration.taskExecutor()
                .corePoolSize(2)
                .maxPoolSize(4)
                .queueCapacity(128);

        registration.interceptors(
                new ChannelInterceptor() {
                    @Override
                    public Message<?> preSend(
                            Message<?> message,
                            MessageChannel channel
                    ) {
                        return access.outbound(message);
                    }
                }
        );
    }
}
