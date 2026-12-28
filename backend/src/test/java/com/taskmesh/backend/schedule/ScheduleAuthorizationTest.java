package com.taskmesh.backend.schedule;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobSchedule;

import com.taskmesh.backend.event.LifecycleEventService;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.audit.AuditWriteService;
import com.taskmesh.backend.repository.JobScheduleRepository;

import com.taskmesh.common.domain.JobStatus;
import com.taskmesh.common.domain.ScheduleStatus;
import com.taskmesh.common.domain.ScheduleType;
import com.taskmesh.common.domain.UserRole;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityNotFoundException;
import jakarta.persistence.LockModeType;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static com.taskmesh.backend.schedule.ScheduleDtos.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ScheduleAuthorizationTest {

    private static final Long ACTOR_ID = 42L;
    private static final Long JOB_ID = 100L;
    private static final Long SCHEDULE_ID = 200L;

    private final LifecycleEventService events =
            mock(LifecycleEventService.class);

    private final JobScheduleRepository schedules =
            mock(JobScheduleRepository.class);

    private final AppUserRepository users =
            mock(AppUserRepository.class);

    private final AuditWriteService audits =
            mock(AuditWriteService.class);

    private final EntityManager entityManager =
            mock(EntityManager.class);

    private final ScheduleResumptionCalculator calculator =
            mock(ScheduleResumptionCalculator.class);

    private final AppUser actor =
            mock(AppUser.class);

    private final Job job =
            mock(Job.class);

    private final JobSchedule schedule =
            mock(JobSchedule.class);

    private ScheduleService service;

    @BeforeEach
    void prepare() {

        service = new ScheduleService(
                events,
                schedules,
                users,
                audits,
                entityManager,
                calculator
        );

        Jwt jwt = Jwt.withTokenValue(
                        "schedule-authorization-test"
                )
                .header("alg", "none")
                .subject(ACTOR_ID.toString())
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

        when(actor.getId()).thenReturn(ACTOR_ID);
        when(actor.isEnabled()).thenReturn(true);
        when(actor.getRole()).thenReturn(UserRole.OPERATOR);
    }

    @AfterEach
    void cleanup() {

        SecurityContextHolder.clearContext();
    }

    private ScheduleConfigRequest configuration() {

        return new ScheduleConfigRequest(
                ScheduleType.FIXED_RATE,
                null,
                60L,
                "UTC",
                Instant.parse("2030-01-01T00:00:00Z"),
                null,
                10L
        );
    }

    private ScheduleLifecycleRequest request() {

        return new ScheduleLifecycleRequest(4L);
    }

    private void configureOwnedSchedule() {

        when(schedules.findById(SCHEDULE_ID))
                .thenReturn(Optional.of(schedule));

        when(schedule.getJobId())
                .thenReturn(JOB_ID);

        when(schedule.getVersion())
                .thenReturn(4L);

        when(schedule.getStatus())
                .thenReturn(ScheduleStatus.PAUSED);

        when(schedule.getScheduleType())
                .thenReturn(ScheduleType.FIXED_RATE);

        when(schedule.getTimezone())
                .thenReturn("UTC");

        when(schedule.getIntervalSeconds())
                .thenReturn(60L);

        when(entityManager.find(
                Job.class,
                JOB_ID,
                LockModeType.PESSIMISTIC_WRITE
        )).thenReturn(job);

        when(job.getId()).thenReturn(JOB_ID);

        when(job.getCreatedBy())
                .thenReturn(ACTOR_ID);

        when(job.getStatus())
                .thenReturn(JobStatus.ACTIVE);
    }

    private void assertRejected(
            String code,
            Executable operation
    ) {

        var rejected = assertThrows(
                ScheduleApiException.class,
                operation
        );

        assertEquals(
                code,
                rejected.getErrorCode()
        );

        verifyNoInteractions(
                audits,
                events,
                calculator
        );

        verify(
                schedules,
                never()
        ).saveAndFlush(any(JobSchedule.class));
    }

    private void assertAllMutationsDenied() {

        List<Executable> operations = List.of(

                () -> service.create(
                        JOB_ID,
                        configuration()
                ),

                () -> service.update(
                        SCHEDULE_ID,

                        new UpdateScheduleRequest(
                                configuration(),
                                4L
                        )
                ),

                () -> service.transition(
                        SCHEDULE_ID,
                        "pause",
                        request()
                ),

                () -> service.transition(
                        SCHEDULE_ID,
                        "resume",
                        request()
                ),

                () -> service.transition(
                        SCHEDULE_ID,
                        "cancel",
                        request()
                )
        );

        for (Executable operation : operations) {

            // Simulate a fresh pre-lock account read
            // before each independently tested command.

            when(actor.isEnabled()).thenReturn(true);

            when(actor.getRole())
                    .thenReturn(UserRole.OPERATOR);

            assertRejected(
                    "SCHEDULE_ACCESS_DENIED",
                    operation
            );
        }

        verify(
                entityManager,
                times(5)
        ).refresh(
                actor,
                LockModeType.PESSIMISTIC_READ
        );

        verifyNoInteractions(schedules);
    }

    @Test
    void shouldRejectAllMutationsAfterLockedAccountDeactivation() {

        doAnswer(invocation -> {

            when(actor.isEnabled()).thenReturn(false);

            return null;

        }).when(entityManager).refresh(
                actor,
                LockModeType.PESSIMISTIC_READ
        );

        assertAllMutationsDenied();
    }

    @Test
    void shouldRejectAllMutationsAfterLockedRoleDemotion() {

        doAnswer(invocation -> {

            when(actor.getRole())
                    .thenReturn(UserRole.VIEWER);

            return null;

        }).when(entityManager).refresh(
                actor,
                LockModeType.PESSIMISTIC_READ
        );

        assertAllMutationsDenied();
    }

    @Test
    void shouldRejectAllMutationsWhenLockedAccountDisappears() {

        doThrow(new EntityNotFoundException())
                .when(entityManager)
                .refresh(
                        actor,
                        LockModeType.PESSIMISTIC_READ
                );

        assertAllMutationsDenied();
    }

    @Test
    void shouldRejectInvalidLifecycleRequestsBeforeScheduleLookup() {

        for (Long id : new Long[]{null, 0L, -1L}) {

            assertRejected(
                    "INVALID_SCHEDULE_QUERY",

                    () -> service.transition(
                            id,
                            "pause",
                            request()
                    )
            );
        }

        for (Long version : new Long[]{null, -1L}) {

            assertRejected(
                    "INVALID_SCHEDULE_QUERY",

                    () -> service.transition(
                            SCHEDULE_ID,
                            "resume",

                            new ScheduleLifecycleRequest(
                                    version
                            )
                    )
            );
        }

        assertRejected(
                "INVALID_SCHEDULE_QUERY",

                () -> service.transition(
                        SCHEDULE_ID,
                        "pause",
                        null
                )
        );

        assertRejected(
                "INVALID_SCHEDULE_QUERY",

                () -> service.transition(
                        SCHEDULE_ID,
                        null,
                        request()
                )
        );

        assertRejected(
                "INVALID_SCHEDULE_TRANSITION",

                () -> service.transition(
                        SCHEDULE_ID,
                        "force-resume",
                        request()
                )
        );

        verifyNoInteractions(schedules);
    }

    @Test
    void shouldRejectInvalidDirectCreationRequests() {

        for (Long id : new Long[]{null, 0L, -1L}) {

            assertRejected(
                    "INVALID_SCHEDULE_QUERY",

                    () -> service.create(
                            id,
                            configuration()
                    )
            );
        }

        assertRejected(
                "INVALID_SCHEDULE_CONFIGURATION",

                () -> service.create(
                        JOB_ID,
                        null
                )
        );

        verifyNoInteractions(schedules);
    }

    @Test
    void shouldRejectInvalidDirectConfigurationUpdates() {

        for (var invalid : new UpdateScheduleRequest[]{
                null,

                new UpdateScheduleRequest(null, 4L),

                new UpdateScheduleRequest(
                        configuration(), null
                ),

                new UpdateScheduleRequest(
                        configuration(), -1L
                )
        }) {

            assertRejected(
                    "INVALID_SCHEDULE_QUERY",

                    () -> service.update(
                            SCHEDULE_ID,
                            invalid
                    )
            );
        }

        assertRejected(
                "INVALID_SCHEDULE_QUERY",

                () -> service.update(
                        0L,

                        new UpdateScheduleRequest(
                                configuration(),
                                4L
                        )
                )
        );

        verifyNoInteractions(schedules);
    }

    @Test
    void shouldRejectForeignJobAfterLockedOwnershipRefresh() {

        configureOwnedSchedule();

        doAnswer(invocation -> {

            when(job.getCreatedBy())
                    .thenReturn(ACTOR_ID + 1);

            return null;

        }).when(entityManager).refresh(
                job,
                LockModeType.PESSIMISTIC_WRITE
        );

        assertRejected(
                "JOB_NOT_FOUND",

                () -> service.transition(
                        SCHEDULE_ID,
                        "resume",
                        request()
                )
        );

        verify(
                entityManager,
                never()
        ).refresh(
                schedule,
                LockModeType.PESSIMISTIC_WRITE
        );
    }

    @Test
    void shouldRejectStaleVersionAfterCanonicalLockOrder() {

        configureOwnedSchedule();

        when(schedule.getVersion())
                .thenReturn(5L);

        assertRejected(
                "SCHEDULE_VERSION_CONFLICT",

                () -> service.transition(
                        SCHEDULE_ID,
                        "resume",
                        request()
                )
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
                job,
                LockModeType.PESSIMISTIC_WRITE
        );

        ordered.verify(entityManager).refresh(
                schedule,
                LockModeType.PESSIMISTIC_WRITE
        );
    }

    @Test
    void shouldRejectChangedScheduleParentAfterLockedRefresh() {

        configureOwnedSchedule();

        doAnswer(invocation -> {

            when(schedule.getJobId())
                    .thenReturn(JOB_ID + 1);

            return null;

        }).when(entityManager).refresh(
                schedule,
                LockModeType.PESSIMISTIC_WRITE
        );

        assertRejected(
                "SCHEDULE_NOT_FOUND",

                () -> service.transition(
                        SCHEDULE_ID,
                        "resume",
                        request()
                )
        );
    }

    @Test
    void shouldRejectScheduleDeletedDuringLockedRefresh() {

        configureOwnedSchedule();

        doThrow(new EntityNotFoundException())
                .when(entityManager)
                .refresh(
                        schedule,
                        LockModeType.PESSIMISTIC_WRITE
                );

        assertRejected(
                "SCHEDULE_NOT_FOUND",

                () -> service.transition(
                        SCHEDULE_ID,
                        "pause",
                        request()
                )
        );
    }

    @Test
    void shouldRejectResumeAfterLockedParentArchival() {

        configureOwnedSchedule();

        doAnswer(invocation -> {

            when(job.getStatus())
                    .thenReturn(JobStatus.ARCHIVED);

            return null;

        }).when(entityManager).refresh(
                job,
                LockModeType.PESSIMISTIC_WRITE
        );

        assertRejected(
                "INVALID_JOB_STATUS",

                () -> service.transition(
                        SCHEDULE_ID,
                        "resume",
                        request()
                )
        );
    }

    @Test
    void shouldRejectParentDeletedDuringLockedRefresh() {

        configureOwnedSchedule();

        doThrow(new EntityNotFoundException())
                .when(entityManager)
                .refresh(
                        job,
                        LockModeType.PESSIMISTIC_WRITE
                );

        assertRejected(
                "JOB_NOT_FOUND",

                () -> service.transition(
                        SCHEDULE_ID,
                        "resume",
                        request()
                )
        );

        verify(
                entityManager,
                never()
        ).refresh(
                schedule,
                LockModeType.PESSIMISTIC_WRITE
        );
    }
}
