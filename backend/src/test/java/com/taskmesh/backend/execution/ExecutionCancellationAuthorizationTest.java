package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.event.LifecycleEventService;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.audit.AuditWriteService;
import com.taskmesh.backend.repository.JobExecutionRepository;

import com.taskmesh.common.domain.UserRole;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityNotFoundException;
import jakarta.persistence.LockModeType;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static com.taskmesh.backend.execution.ExecutionDtos.CancelExecutionRequest;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ExecutionCancellationAuthorizationTest {

    private static final long ACTOR_ID = 42L;

    private static final long JOB_ID = 100L;

    private static final UUID EXECUTION_ID =
            UUID.fromString(
                    "c2532619-ab9d-4442-8585-a90402404242"
            );

    private final LifecycleEventService events =
            mock(LifecycleEventService.class);

    private final JobExecutionRepository executions =
            mock(JobExecutionRepository.class);

    private final AppUserRepository users =
            mock(AppUserRepository.class);

    private final AuditWriteService audits =
            mock(AuditWriteService.class);

    private final EntityManager entityManager =
            mock(EntityManager.class);

    private final AppUser actor =
            mock(AppUser.class);

    private final Job job =
            mock(Job.class);

    private final JobExecution execution =
            mock(JobExecution.class);

    private ExecutionService service;

    @BeforeEach
    void setUp() {

        service = new ExecutionService(
                events,
                executions,
                users,
                audits,
                entityManager,
                mock(ExecutionLifecycleService.class),
                Optional.empty()
        );

        Jwt jwt = Jwt.withTokenValue("unit-test-token")

                .header("alg", "none")

                .subject(Long.toString(ACTOR_ID))

                .build();

        var authentication =
                new JwtAuthenticationToken(
                        jwt,
                        List.of(
                                new SimpleGrantedAuthority(
                                        "ROLE_OPERATOR"
                                )
                        )
                );

        SecurityContextHolder.getContext()
                .setAuthentication(authentication);

        when(users.findById(ACTOR_ID))
                .thenReturn(Optional.of(actor));

        when(actor.getId())
                .thenReturn(ACTOR_ID);

        when(actor.isEnabled())
                .thenReturn(true);

        when(actor.getRole())
                .thenReturn(UserRole.OPERATOR);
    }

    @AfterEach
    void tearDown() {

        SecurityContextHolder.clearContext();
    }

    private void assertRejected(
            String expectedCode,
            UUID executionId,
            CancelExecutionRequest request
    ) {

        ExecutionApiException exception =
                assertThrows(
                        ExecutionApiException.class,
                        () -> service.cancel(
                                executionId,
                                request
                        )
                );

        assertEquals(
                expectedCode,
                exception.getErrorCode()
        );

        verifyNoInteractions(
                audits,
                events
        );
    }

    private void assertNoExecutionAccess() {

        verifyNoInteractions(executions);

        verify(
                entityManager,
                never()
        ).refresh(
                execution,
                LockModeType.PESSIMISTIC_WRITE
        );
    }

    @Test
    void shouldRejectNullExecutionIdentifier() {

        assertRejected(
                "INVALID_EXECUTION_QUERY",
                null,
                new CancelExecutionRequest(0L)
        );

        assertNoExecutionAccess();
    }

    @Test
    void shouldRejectNilExecutionIdentifier() {

        assertRejected(
                "INVALID_EXECUTION_QUERY",
                new UUID(0L, 0L),
                new CancelExecutionRequest(0L)
        );

        assertNoExecutionAccess();
    }

    @Test
    void shouldRejectMissingCancellationRequest() {

        assertRejected(
                "INVALID_EXECUTION_QUERY",
                EXECUTION_ID,
                null
        );

        assertNoExecutionAccess();
    }

    @Test
    void shouldRejectMissingExpectedVersion() {

        assertRejected(
                "INVALID_EXECUTION_QUERY",
                EXECUTION_ID,
                new CancelExecutionRequest(null)
        );

        assertNoExecutionAccess();
    }

    @Test
    void shouldRejectNegativeExpectedVersion() {

        assertRejected(
                "INVALID_EXECUTION_QUERY",
                EXECUTION_ID,
                new CancelExecutionRequest(-1L)
        );

        assertNoExecutionAccess();
    }

    @Test
    void shouldRejectAccountDisabledBeforeLockedRefresh() {

        doAnswer(invocation -> {

            when(actor.isEnabled())
                    .thenReturn(false);

            return null;

        }).when(entityManager).refresh(
                actor,
                LockModeType.PESSIMISTIC_READ
        );

        assertRejected(
                "EXECUTION_ACCESS_DENIED",
                EXECUTION_ID,
                new CancelExecutionRequest(0L)
        );

        verify(entityManager).refresh(
                actor,
                LockModeType.PESSIMISTIC_READ
        );

        assertNoExecutionAccess();
    }

    @Test
    void shouldRejectAccountDemotedBeforeLockedRefresh() {

        doAnswer(invocation -> {

            when(actor.getRole())
                    .thenReturn(UserRole.VIEWER);

            return null;

        }).when(entityManager).refresh(
                actor,
                LockModeType.PESSIMISTIC_READ
        );

        assertRejected(
                "EXECUTION_ACCESS_DENIED",
                EXECUTION_ID,
                new CancelExecutionRequest(0L)
        );

        assertNoExecutionAccess();
    }

    @Test
    void shouldRejectMissingAccountDuringLockedRefresh() {

        doThrow(new EntityNotFoundException())

                .when(entityManager)

                .refresh(
                        actor,
                        LockModeType.PESSIMISTIC_READ
                );

        assertRejected(
                "EXECUTION_ACCESS_DENIED",
                EXECUTION_ID,
                new CancelExecutionRequest(0L)
        );

        assertNoExecutionAccess();
    }

    private void configureExecutionOwner(long ownerId) {

        when(executions.findByExecutionId(EXECUTION_ID))
                .thenReturn(Optional.of(execution));

        when(execution.getJobId())
                .thenReturn(JOB_ID);

        when(entityManager.find(
                Job.class,
                JOB_ID,
                LockModeType.PESSIMISTIC_WRITE
        )).thenReturn(job);

        when(job.getCreatedBy())
                .thenReturn(ownerId);
    }

    @Test
    void shouldRejectForeignExecutionBeforeExecutionLock() {

        configureExecutionOwner(ACTOR_ID + 1);

        assertRejected(
                "EXECUTION_NOT_FOUND",
                EXECUTION_ID,
                new CancelExecutionRequest(0L)
        );

        verify(
                entityManager,
                never()
        ).refresh(
                execution,
                LockModeType.PESSIMISTIC_WRITE
        );

        verify(
                executions,
                never()
        ).saveAndFlush(
                any(JobExecution.class)
        );
    }

    @Test
    void shouldRejectStaleVersionAfterCanonicalLocks() {

        configureExecutionOwner(ACTOR_ID);

        when(execution.getVersion())
                .thenReturn(4L);

        assertRejected(
                "EXECUTION_VERSION_CONFLICT",
                EXECUTION_ID,
                new CancelExecutionRequest(3L)
        );

        var ordered = inOrder(entityManager);

        ordered.verify(entityManager).refresh(
                actor,
                LockModeType.PESSIMISTIC_READ
        );

        ordered.verify(entityManager).find(
                Job.class,
                JOB_ID,
                LockModeType.PESSIMISTIC_WRITE
        );

        ordered.verify(entityManager).refresh(
                execution,
                LockModeType.PESSIMISTIC_WRITE
        );

        verify(
                executions,
                never()
        ).saveAndFlush(
                any(JobExecution.class)
        );
    }

    private void assertTriggerAccessDenied() {

        var rejected = assertThrows(
                ExecutionApiException.class,
                () -> service.trigger(JOB_ID)
        );

        assertEquals(
                "EXECUTION_ACCESS_DENIED",
                rejected.getErrorCode()
        );

        verifyNoInteractions(
                executions,
                audits,
                events
        );
    }

    @Test
    void shouldRejectManualTriggerAfterLockedAccountDeactivation() {

        doAnswer(invocation -> {

            when(actor.isEnabled())
                    .thenReturn(false);

            return null;

        }).when(entityManager).refresh(
                actor,
                LockModeType.PESSIMISTIC_READ
        );

        assertTriggerAccessDenied();

        verify(entityManager).refresh(
                actor,
                LockModeType.PESSIMISTIC_READ
        );
    }

    @Test
    void shouldRejectManualTriggerAfterLockedRoleDemotion() {

        doAnswer(invocation -> {

            when(actor.getRole())
                    .thenReturn(UserRole.VIEWER);

            return null;

        }).when(entityManager).refresh(
                actor,
                LockModeType.PESSIMISTIC_READ
        );

        assertTriggerAccessDenied();

        verify(entityManager).refresh(
                actor,
                LockModeType.PESSIMISTIC_READ
        );
    }

    @Test
    void shouldRejectAdministrativeBatchAfterDemotionToOperator() {

        when(actor.getRole())
                .thenReturn(UserRole.ADMIN);

        doAnswer(invocation -> {

            when(actor.getRole())
                    .thenReturn(UserRole.OPERATOR);

            return null;

        }).when(entityManager).refresh(
                actor,
                LockModeType.PESSIMISTIC_READ
        );

        var request =
                new ExecutionDtos.AdminCancellationRequest(
                        List.of(
                                new ExecutionDtos
                                    .AdminCancellationItem(
                                        EXECUTION_ID,
                                        0L
                                    )
                        )
                );

        var rejected = assertThrows(
                ExecutionApiException.class,

                () -> service.cancelBatch(
                        JOB_ID,
                        request
                )
        );

        assertEquals(
                "EXECUTION_ACCESS_DENIED",
                rejected.getErrorCode()
        );

        verifyNoInteractions(
                executions,
                audits,
                events
        );
    }

    @Test
    void shouldRejectInvalidDirectAdministrativeBatchRequests() {

        when(actor.getRole())
                .thenReturn(UserRole.ADMIN);

        var item =
                new ExecutionDtos.AdminCancellationItem(
                        EXECUTION_ID,
                        0L
                );

        var requests =
                new ExecutionDtos.AdminCancellationRequest[]{
                        null,

                        new ExecutionDtos
                            .AdminCancellationRequest(null),

                        new ExecutionDtos
                            .AdminCancellationRequest(List.of()),

                        new ExecutionDtos
                            .AdminCancellationRequest(
                                List.of(item, item)
                            ),

                        new ExecutionDtos
                            .AdminCancellationRequest(
                                java.util.Collections
                                    .singletonList(null)
                            )
                };

        for (var request : requests) {

            var rejected = assertThrows(
                    ExecutionApiException.class,

                    () -> service.cancelBatch(
                            JOB_ID,
                            request
                    )
            );

            assertEquals(
                    "INVALID_EXECUTION_QUERY",
                    rejected.getErrorCode()
            );
        }

        verifyNoInteractions(
                executions,
                audits,
                events
        );
    }


}
