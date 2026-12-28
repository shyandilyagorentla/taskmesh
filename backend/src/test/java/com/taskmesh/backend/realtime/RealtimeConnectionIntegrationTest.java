package com.taskmesh.backend.realtime;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.security.JwtService;
import com.taskmesh.common.domain.UserRole;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "taskmesh.realtime.enabled=true"
)
@ActiveProfiles("test")
class RealtimeConnectionIntegrationTest {

    @LocalServerPort
    int port;

    @Autowired
    AppUserRepository users;

    @Autowired
    JwtService tokens;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    RealtimeSignals signals;

    @Autowired
    PlatformTransactionManager transactions;

    private AppUser account(UserRole role) {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        var user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName("Realtime Integration User");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(role);
        user.setEnabled(true);

        return users.saveAndFlush(user);
    }

    private static final class Connection
            implements WebSocket.Listener, AutoCloseable {

        final LinkedBlockingQueue<String> frames =
                new LinkedBlockingQueue<>();

        final StringBuilder partial = new StringBuilder();

        WebSocket socket;

        @Override
        public void onOpen(WebSocket socket) {
            socket.request(1);
        }

        @Override
        public CompletionStage<?> onText(
                WebSocket socket,
                CharSequence data,
                boolean last
        ) {

            partial.append(data);

            if (last) {

                String text = partial.toString();

                partial.setLength(0);

                if (!text.isBlank()) {
                    frames.add(text);
                }
            }

            socket.request(1);

            return null;
        }

        @Override
        public CompletionStage<?> onClose(
                WebSocket socket,
                int code,
                String reason
        ) {
            frames.add("CLOSED");
            return null;
        }

        @Override
        public void onError(
                WebSocket socket,
                Throwable error
        ) {
            frames.add("CLOSED");
        }

        void send(String frame) {
            socket.sendText(frame + "\0", true).join();
        }

        String next() throws InterruptedException {

            String frame = frames.poll(
                    20, TimeUnit.SECONDS
            );

            assertNotNull(frame, "No WebSocket frame received");

            return frame;
        }

        void connect(String token) {

            send(
                    "CONNECT\n"
                    + "accept-version:1.2\n"
                    + "host:localhost\n"
                    + "heart-beat:0,0\n"
                    + "Authorization:Bearer " + token
                    + "\n\n"
            );
        }

        void subscribe(String destination) {

            send(
                    "SUBSCRIBE\n"
                    + "id:operations\n"
                    + "destination:" + destination
                    + "\nack:auto\n\n"
            );
        }

        @Override
        public void close() {
            if (socket != null) socket.abort();
        }
    }

    private Connection open() {

        var connection = new Connection();

        connection.socket = HttpClient.newHttpClient()
                .newWebSocketBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .subprotocols("v12.stomp")
                .buildAsync(
                        URI.create(
                                "ws://127.0.0.1:"
                                + port
                                + "/ws/operations"
                        ),
                        connection
                )
                .join();

        return connection;
    }

    @Test
    void administratorReceivesLiveNotifications()
            throws Exception {

        var admin = account(UserRole.ADMIN);

        try (var connection = open()) {

            connection.connect(
                    tokens.issueAccessToken(admin)
                            .getTokenValue()
            );

            assertTrue(
                    connection.next().startsWith("CONNECTED")
            );

            connection.subscribe(
                    RealtimeAccess.DESTINATION
            );

            assertTrue(
                    connection.next().startsWith("MESSAGE")
            );

            new TransactionTemplate(transactions)
                    .executeWithoutResult(status ->
                            signals.afterCommit(
                                    RealtimeSignals.Change.EXECUTION
                            )
                    );

            String frame = connection.next();

            assertTrue(frame.startsWith("MESSAGE"));
            assertTrue(frame.contains("EXECUTION"));
            assertFalse(frame.contains("passwordHash"));
            assertFalse(frame.contains("Authorization"));

        } finally {
            users.deleteById(admin.getId());
        }
    }

    @Test
    void viewerCannotConnect()
            throws Exception {

        var viewer = account(UserRole.VIEWER);

        try (var connection = open()) {

            connection.connect(
                    tokens.issueAccessToken(viewer)
                            .getTokenValue()
            );

            String frame = connection.next();

            assertTrue(
                    frame.startsWith("ERROR")
                    || frame.equals("CLOSED")
            );

        } finally {
            users.deleteById(viewer.getId());
        }
    }

    @Test
    void invalidJwtCannotConnect()
            throws Exception {

        try (var connection = open()) {

            connection.connect("invalid-jwt");

            String frame = connection.next();

            assertTrue(
                    frame.startsWith("ERROR")
                    || frame.equals("CLOSED")
            );
        }
    }

    @Test
    void administratorCannotSubscribeToOtherDestinations()
            throws Exception {

        var admin = account(UserRole.ADMIN);

        try (var connection = open()) {

            connection.connect(
                    tokens.issueAccessToken(admin)
                            .getTokenValue()
            );

            assertTrue(
                    connection.next().startsWith("CONNECTED")
            );

            connection.subscribe("/topic/unauthorized");

            String frame = connection.next();

            assertTrue(
                    frame.startsWith("ERROR")
                    || frame.equals("CLOSED")
            );

        } finally {
            users.deleteById(admin.getId());
        }
    }

    @Test
    void clientsCannotPublishBrokerMessages()
            throws Exception {

        var admin = account(UserRole.ADMIN);

        try (var connection = open()) {

            connection.connect(
                    tokens.issueAccessToken(admin)
                            .getTokenValue()
            );

            assertTrue(
                    connection.next().startsWith("CONNECTED")
            );

            connection.send(
                    "SEND\n"
                    + "destination:/topic/operations\n\n"
                    + "unauthorized publication"
            );

            String frame = connection.next();

            assertTrue(
                    frame.startsWith("ERROR")
                    || frame.equals("CLOSED")
            );

        } finally {
            users.deleteById(admin.getId());
        }
    }

    @Test
    void actualPostgresRollbackDoesNotSignal() {

        var isolated = new RealtimeSignals();

        var transaction =
                new TransactionTemplate(transactions);

        transaction.executeWithoutResult(status -> {

            isolated.afterCommit(
                    RealtimeSignals.Change.LOGS
            );

            status.setRollbackOnly();
        });

        assertTrue(isolated.drain().isEmpty());

        transaction.executeWithoutResult(status ->
                isolated.afterCommit(
                        RealtimeSignals.Change.LOGS
                )
        );

        assertTrue(
                isolated.drain().contains(
                        RealtimeSignals.Change.LOGS
                )
        );
    }
}
