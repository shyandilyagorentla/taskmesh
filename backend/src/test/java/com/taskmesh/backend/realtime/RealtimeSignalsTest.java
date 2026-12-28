package com.taskmesh.backend.realtime;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static com.taskmesh.backend.realtime.RealtimeSignals.Change.*;

class RealtimeSignalsTest {

    @AfterEach
    void cleanup() {

        if (TransactionSynchronizationManager
                .isSynchronizationActive()) {

            TransactionSynchronizationManager
                    .clearSynchronization();
        }

        TransactionSynchronizationManager
                .setActualTransactionActive(false);
    }

    private void begin() {

        TransactionSynchronizationManager
                .initSynchronization();

        TransactionSynchronizationManager
                .setActualTransactionActive(true);
    }

    @Test
    void ignoresChangesOutsideTransaction() {

        var signals = new RealtimeSignals();

        signals.afterCommit(EXECUTION);

        assertTrue(signals.drain().isEmpty());
    }

    @Test
    void defersNotificationUntilCommit() {

        var signals = new RealtimeSignals();

        begin();

        signals.afterCommit(EXECUTION);

        assertTrue(signals.drain().isEmpty());

        TransactionSynchronizationManager
                .getSynchronizations()
                .forEach(sync -> sync.afterCommit());

        assertEquals(
                Set.of(EXECUTION),
                signals.drain()
        );
    }

    @Test
    void rollbackDoesNotPublish() {

        var signals = new RealtimeSignals();

        begin();

        signals.afterCommit(LOGS);

        TransactionSynchronizationManager
                .getSynchronizations()
                .forEach(sync -> sync.afterCompletion(1));

        assertTrue(signals.drain().isEmpty());
    }

    @Test
    void coalescesRepeatedNotifications() {

        var signals = new RealtimeSignals();

        for (int index = 0; index < 10000; index++) {
            signals.mark(EXECUTION);
        }

        signals.mark(WORKERS);
        signals.mark(LOGS);

        assertEquals(
                Set.of(EXECUTION, WORKERS, LOGS),
                signals.drain()
        );

        assertTrue(signals.drain().isEmpty());
    }
}
