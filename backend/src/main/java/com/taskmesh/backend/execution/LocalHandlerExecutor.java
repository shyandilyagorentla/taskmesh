package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.BoundedHandlerExecutor;
import com.taskmesh.common.execution.HandlerExecutionOutcome;
import com.taskmesh.common.execution.JobExecutionContext;
import com.taskmesh.common.execution.JobHandlerRegistry;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletionStage;

public final class LocalHandlerExecutor
        implements AutoCloseable {

    private final BoundedHandlerExecutor delegate;

    public LocalHandlerExecutor(
            JobHandlerRegistry registry,
            int maxConcurrentHandlers
    ) {

        Objects.requireNonNull(registry);

        if (maxConcurrentHandlers < 1
                || maxConcurrentHandlers > 8) {

            throw new IllegalArgumentException(
                    "Handler concurrency must be between 1 and 8"
            );
        }

        this.delegate = new BoundedHandlerExecutor(
                registry,
                maxConcurrentHandlers,
                "Local handler capacity unavailable"
        );
    }

    public Optional<Reservation> tryReserve() {

        return delegate.tryReserve()
                .map(Reservation::new);
    }

    public final class Reservation
            implements AutoCloseable {

        private final LocalHandlerExecutor owner =
                LocalHandlerExecutor.this;

        private final BoundedHandlerExecutor.Reservation reservation;

        private Reservation(
                BoundedHandlerExecutor.Reservation reservation
        ) {

            this.reservation =
                    Objects.requireNonNull(reservation);
        }

        public CompletionStage<Void> released() {

            return reservation.released();
        }

        @Override
        public void close() {

            reservation.close();
        }
    }

    public HandlerExecutionOutcome run(
            JobExecutionContext context
    ) {

        return delegate.run(context);
    }

    public HandlerExecutionOutcome runReserved(
            JobExecutionContext context,
            Reservation reservation
    ) {

        Objects.requireNonNull(context);
        Objects.requireNonNull(reservation);

        if (reservation.owner != this) {

            throw new IllegalArgumentException(
                    "Reservation belongs to another executor"
            );
        }

        return delegate.runReserved(
                context,
                reservation.reservation
        );
    }

    public int maxConcurrentHandlers() {

        return delegate.maxConcurrentHandlers();
    }

    @Override
    public void close() {

        delegate.close();
    }
}
