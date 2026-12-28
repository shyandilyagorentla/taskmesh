package com.taskmesh.backend.realtime;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Component
@ConditionalOnProperty(
        name = "taskmesh.realtime.enabled",
        havingValue = "true",
        matchIfMissing = true
)
public final class RealtimePublisher {

    private static final Logger LOG =
            LoggerFactory.getLogger(RealtimePublisher.class);

    private final RealtimeSignals signals;

    private final RealtimeAccess access;

    private final SimpMessagingTemplate messaging;

    private final ScheduledExecutorService executor =
            Executors.newSingleThreadScheduledExecutor(
                    task -> {
                        Thread thread = new Thread(
                                task,
                                "realtime-notifications"
                        );
                        thread.setDaemon(true);
                        return thread;
                    }
            );

    private long nextRefresh;

    public RealtimePublisher(
            RealtimeSignals signals,
            RealtimeAccess access,
            SimpMessagingTemplate messaging
    ) {
        this.signals = signals;
        this.access = access;
        this.messaging = messaging;
    }

    @PostConstruct
    public void start() {

        executor.scheduleWithFixedDelay(
                this::flushSafely,
                1, 1, TimeUnit.SECONDS
        );
    }

    void flushSafely() {

        try {

            if (access.activeSubscribers() == 0) {
                nextRefresh = 0;
                return;
            }

            var changes = signals.drain();
            long now = System.nanoTime();

            if (nextRefresh == 0
                    || now - nextRefresh >= 0) {

                changes.add(RealtimeSignals.Change.REFRESH);

                nextRefresh = now
                        + TimeUnit.SECONDS.toNanos(15);
            }

            if (changes.isEmpty()) {
                return;
            }

            String body = changes.stream()
                    .map(change -> "\"" + change.name() + "\"")
                    .collect(
                            Collectors.joining(
                                    ",",
                                    "{\"changes\":[",
                                    "]}"
                            )
                    );

            // No execution payloads, log messages, credentials,
            // user identities or worker secrets are transmitted.
            messaging.convertAndSend(
                    RealtimeAccess.DESTINATION,
                    body
            );

        } catch (RuntimeException exception) {

            // Notifications are best-effort; REST polling repairs
            // missed updates without affecting durable execution.
            LOG.warn("Realtime notification delivery unavailable");
        }
    }

    @PreDestroy
    public void stop() {
        executor.shutdownNow();
    }
}
