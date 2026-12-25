package com.taskmesh.backend.execution;

import com.taskmesh.backend.execution
        .DistributedClaimEligibilityService.ClaimRequest;

import com.taskmesh.common.execution.WorkerExecutionGrant;

import org.springframework.boot.autoconfigure.condition
        .ConditionalOnProperty;

import org.springframework.stereotype.Service;

import org.springframework.transaction.support
        .TransactionSynchronizationManager;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Establishes one new execution ownership and
 * delivers its grant only after claim commit.
 *
 * Previously claimed assignments are not
 * redelivered through this endpoint.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed.runtime",
        name = "enabled",
        havingValue = "true"
)
public class DistributedWorkerClaimHandoffService {

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    private final DistributedWorkerClaimDiscoveryService discovery;

    private final DistributedExecutionClaimService claims;

    private final DistributedExecutionGrantService grants;

    public DistributedWorkerClaimHandoffService(
            DistributedWorkerClaimDiscoveryService discovery,
            DistributedExecutionClaimService claims,
            DistributedExecutionGrantService grants
    ) {

        this.discovery = Objects.requireNonNull(discovery);

        this.claims = Objects.requireNonNull(claims);

        this.grants = Objects.requireNonNull(grants);
    }

    public Optional<WorkerExecutionGrant> claimNext(
            String authenticatedWorkerId,
            UUID workerInstanceId
    ) {

        if (authenticatedWorkerId == null
                || !authenticatedWorkerId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )
                || workerInstanceId == null
                || NIL_UUID.equals(workerInstanceId)) {

            throw new IllegalArgumentException(
                    "Invalid worker claim identity"
            );
        }

        if (TransactionSynchronizationManager
                .isActualTransactionActive()) {

            throw new IllegalStateException(
                    "Worker claim handoff must not run "
                            + "inside an enclosing transaction"
            );
        }

        var candidates = discovery.discover(
                authenticatedWorkerId,
                workerInstanceId
        );

        for (UUID eventId : candidates) {

            var request = new ClaimRequest(
                    eventId,
                    authenticatedWorkerId,
                    workerInstanceId
            );

            /*
             * This call uses the transactional service
             * proxy. On successful return, ownership
             * has committed.
             */
            var committed = claims.claim(request);

            if (committed.isEmpty()) {

                continue;
            }

            /*
             * Never establish another claim if grant
             * reconstruction fails after commit.
             *
             * The existing durable lease recovery
             * mechanism will recover abandoned work.
             */
            var grant = grants.findGrant(request)
                    .orElseThrow(() ->
                            new IllegalStateException(
                                    "Committed execution grant unavailable"
                            )
                    );

            if (!grant.assignmentEventId().equals(eventId)
                    || !grant.targets(
                            authenticatedWorkerId,
                            workerInstanceId
                    )) {

                throw new IllegalStateException(
                        "Committed execution grant identity mismatch"
                );
            }

            return Optional.of(grant);
        }

        return Optional.empty();
    }
}
