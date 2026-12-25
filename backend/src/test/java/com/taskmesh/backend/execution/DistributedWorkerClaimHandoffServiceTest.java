package com.taskmesh.backend.execution;

import com.taskmesh.backend.execution
        .DistributedClaimEligibilityService.ClaimRequest;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.execution.WorkerExecutionGrant;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.transaction.support
        .TransactionSynchronizationManager;

import java.time.Instant;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DistributedWorkerClaimHandoffServiceTest {

    private static final String WORKER_ID =
            "claim-handoff-worker";

    private final UUID instanceId = UUID.randomUUID();

    private final UUID firstEvent = UUID.randomUUID();

    private final UUID secondEvent = UUID.randomUUID();

    private DistributedWorkerClaimDiscoveryService discovery;

    private DistributedExecutionClaimService claims;

    private DistributedExecutionGrantService grants;

    private DistributedWorkerClaimHandoffService service;

    private DistributedExecutionClaimService.CommittedClaim committed;

    @BeforeEach
    void prepare() {

        discovery = mock(
                DistributedWorkerClaimDiscoveryService.class
        );

        claims = mock(
                DistributedExecutionClaimService.class
        );

        grants = mock(
                DistributedExecutionGrantService.class
        );

        committed = mock(
                DistributedExecutionClaimService.CommittedClaim.class
        );

        service = new DistributedWorkerClaimHandoffService(
                discovery,
                claims,
                grants
        );
    }

    private ClaimRequest request(UUID eventId) {

        return new ClaimRequest(
                eventId,
                WORKER_ID,
                instanceId
        );
    }

    private WorkerExecutionGrant grant(UUID eventId) {

        Instant started = Instant.now();

        return new WorkerExecutionGrant(
                eventId,
                UUID.randomUUID(),
                1L,
                1L,
                1,
                WORKER_ID,
                instanceId,
                1L,
                1L,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                Map.of("durationMs", 500),
                30,
                started,
                started.plusSeconds(60)
        );
    }

    @Test
    void shouldReturnEmptyWithoutEligibleAssignments() {

        when(discovery.discover(WORKER_ID, instanceId))
                .thenReturn(List.of());

        assertTrue(
                service.claimNext(
                        WORKER_ID,
                        instanceId
                ).isEmpty()
        );

        verifyNoInteractions(claims, grants);
    }

    @Test
    void shouldClaimBeforeRetrievingGrant() {

        var expected = grant(firstEvent);

        when(discovery.discover(WORKER_ID, instanceId))
                .thenReturn(List.of(firstEvent));

        when(claims.claim(request(firstEvent)))
                .thenReturn(Optional.of(committed));

        when(grants.findGrant(request(firstEvent)))
                .thenReturn(Optional.of(expected));

        assertEquals(
                expected,
                service.claimNext(
                        WORKER_ID,
                        instanceId
                ).orElseThrow()
        );

        var order = inOrder(discovery, claims, grants);

        order.verify(discovery)
                .discover(WORKER_ID, instanceId);

        order.verify(claims)
                .claim(request(firstEvent));

        order.verify(grants)
                .findGrant(request(firstEvent));
    }

    @Test
    void shouldContinueAfterRejectedCandidate() {

        var expected = grant(secondEvent);

        when(discovery.discover(WORKER_ID, instanceId))
                .thenReturn(
                        List.of(firstEvent, secondEvent)
                );

        when(claims.claim(request(firstEvent)))
                .thenReturn(Optional.empty());

        when(claims.claim(request(secondEvent)))
                .thenReturn(Optional.of(committed));

        when(grants.findGrant(request(secondEvent)))
                .thenReturn(Optional.of(expected));

        assertEquals(
                expected,
                service.claimNext(
                        WORKER_ID,
                        instanceId
                ).orElseThrow()
        );

        verify(grants, never())
                .findGrant(request(firstEvent));
    }

    @Test
    void shouldReturnEmptyWhenEveryCandidateIsRejected() {

        when(discovery.discover(WORKER_ID, instanceId))
                .thenReturn(
                        List.of(firstEvent, secondEvent)
                );

        when(claims.claim(request(firstEvent)))
                .thenReturn(Optional.empty());

        when(claims.claim(request(secondEvent)))
                .thenReturn(Optional.empty());

        assertTrue(
                service.claimNext(
                        WORKER_ID,
                        instanceId
                ).isEmpty()
        );

        verifyNoInteractions(grants);
    }

    @Test
    void shouldEstablishAtMostOneClaimPerRequest() {

        var expected = grant(firstEvent);

        when(discovery.discover(WORKER_ID, instanceId))
                .thenReturn(
                        List.of(firstEvent, secondEvent)
                );

        when(claims.claim(request(firstEvent)))
                .thenReturn(Optional.of(committed));

        when(grants.findGrant(request(firstEvent)))
                .thenReturn(Optional.of(expected));

        assertTrue(
                service.claimNext(
                        WORKER_ID,
                        instanceId
                ).isPresent()
        );

        verify(claims, never())
                .claim(request(secondEvent));
    }

    @Test
    void shouldStopAfterCommittedClaimWithMissingGrant() {

        when(discovery.discover(WORKER_ID, instanceId))
                .thenReturn(
                        List.of(firstEvent, secondEvent)
                );

        when(claims.claim(request(firstEvent)))
                .thenReturn(Optional.of(committed));

        when(grants.findGrant(request(firstEvent)))
                .thenReturn(Optional.empty());

        assertThrows(
                IllegalStateException.class,
                () -> service.claimNext(
                        WORKER_ID,
                        instanceId
                )
        );

        verify(claims, never())
                .claim(request(secondEvent));
    }

    @Test
    void shouldRejectMismatchedGrantIdentity() {

        var unexpected = grant(secondEvent);

        when(discovery.discover(WORKER_ID, instanceId))
                .thenReturn(List.of(firstEvent));

        when(claims.claim(request(firstEvent)))
                .thenReturn(Optional.of(committed));

        when(grants.findGrant(request(firstEvent)))
                .thenReturn(Optional.of(unexpected));

        assertThrows(
                IllegalStateException.class,
                () -> service.claimNext(
                        WORKER_ID,
                        instanceId
                )
        );
    }

    @Test
    void shouldRejectInvalidWorkerIdentity() {

        assertThrows(
                IllegalArgumentException.class,
                () -> service.claimNext(
                        "invalid worker",
                        instanceId
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> service.claimNext(
                        WORKER_ID,
                        new UUID(0L, 0L)
                )
        );

        verifyNoInteractions(
                discovery,
                claims,
                grants
        );
    }

    @Test
    void shouldRejectEnclosingTransaction() {

        boolean previous =
                TransactionSynchronizationManager
                        .isActualTransactionActive();

        TransactionSynchronizationManager
                .setActualTransactionActive(true);

        try {

            assertThrows(
                    IllegalStateException.class,
                    () -> service.claimNext(
                            WORKER_ID,
                            instanceId
                    )
            );

            verifyNoInteractions(
                    discovery,
                    claims,
                    grants
            );

        } finally {

            TransactionSynchronizationManager
                    .setActualTransactionActive(previous);
        }
    }

    @Test
    void shouldNotContinueAfterClaimFailure() {

        when(discovery.discover(WORKER_ID, instanceId))
                .thenReturn(
                        List.of(firstEvent, secondEvent)
                );

        when(claims.claim(request(firstEvent)))
                .thenThrow(
                        new IllegalStateException(
                                "Controlled claim failure"
                        )
                );

        assertThrows(
                IllegalStateException.class,
                () -> service.claimNext(
                        WORKER_ID,
                        instanceId
                )
        );

        verify(claims, never())
                .claim(request(secondEvent));

        verifyNoInteractions(grants);
    }
}
