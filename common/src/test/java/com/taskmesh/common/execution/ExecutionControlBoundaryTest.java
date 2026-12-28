package com.taskmesh.common.execution;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionControlBoundaryTest {

    @Test
    void shouldPreserveDeadlineAcrossNanoTimeWraparound() {
        AtomicLong clock = new AtomicLong(Long.MAX_VALUE - 5);

        var control = new ExecutionControl(
                Duration.ofNanos(20),
                clock::get
        );

        clock.addAndGet(10);

        assertEquals(10L, control.remainingNanos());
        assertFalse(control.isTimedOut());

        clock.addAndGet(10);

        assertEquals(0L, control.remainingNanos());
        assertTrue(control.isTimedOut());

        var failure = assertThrows(
                JobHandlerException.class,
                control::check
        );

        assertEquals(
                JobHandlerException.Code.TIMED_OUT,
                failure.getCode()
        );
    }

    @Test
    void shouldNotExtendTimeoutWhenClockMovesBackwards() {
        AtomicLong clock = new AtomicLong(1000);

        var control = new ExecutionControl(
                Duration.ofNanos(100),
                clock::get
        );

        clock.set(900);

        assertEquals(100L, control.remainingNanos());

        clock.set(1050);

        assertEquals(50L, control.remainingNanos());
    }

    @Test
    void shouldGiveCancellationPrecedenceOverTimeout() {
        AtomicLong clock = new AtomicLong(0);

        var control = new ExecutionControl(
                Duration.ofNanos(10),
                clock::get
        );

        clock.set(10);
        control.cancel();

        assertTrue(control.isTimedOut());
        assertTrue(control.isCancellationRequested());

        var failure = assertThrows(
                JobHandlerException.class,
                control::check
        );

        assertEquals(
                JobHandlerException.Code.CANCELLED,
                failure.getCode()
        );
    }
}
