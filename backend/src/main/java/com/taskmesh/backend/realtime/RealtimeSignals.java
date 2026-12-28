package com.taskmesh.backend.realtime;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.EnumSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

@Component
@ConditionalOnProperty(
        name = "taskmesh.realtime.enabled",
        havingValue = "true",
        matchIfMissing = true
)
public final class RealtimeSignals {

    public enum Change {
        EXECUTION,
        LOGS,
        WORKERS,
        CONTROL_PLANE,
        REFRESH
    }

    private final AtomicInteger pending = new AtomicInteger();

    public void afterCommit(Change change) {

        if (change == null
                || !TransactionSynchronizationManager
                        .isActualTransactionActive()
                || !TransactionSynchronizationManager
                        .isSynchronizationActive()) {
            return;
        }

        TransactionSynchronizationManager.registerSynchronization(
                new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        mark(change);
                    }
                }
        );
    }

    void mark(Change change) {
        int mask = 1 << change.ordinal();

        pending.getAndUpdate(
                previous -> previous | mask
        );
    }

    Set<Change> drain() {

        int mask = pending.getAndSet(0);

        var result = EnumSet.noneOf(Change.class);

        for (Change change : Change.values()) {
            if ((mask & (1 << change.ordinal())) != 0) {
                result.add(change);
            }
        }

        return result;
    }
}
