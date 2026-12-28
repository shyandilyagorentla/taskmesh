package com.taskmesh.backend.schedule;

import com.taskmesh.backend.event.LifecycleEventService;
import com.taskmesh.common.domain.EventType;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobSchedule;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.audit.AuditWriteService;
import com.taskmesh.backend.repository.JobScheduleRepository;

import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityNotFoundException;
import jakarta.persistence.LockModeType;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;

import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import static com.taskmesh.backend.schedule.ScheduleDtos.*;

@Service
public class ScheduleService {

    private static final Instant MIN_DATE =
            Instant.parse("1970-01-01T00:00:00Z");

    private static final Instant MAX_DATE =
            Instant.parse("9999-12-31T23:59:59Z");

    private final JobScheduleRepository scheduleRepository;

    private final AppUserRepository userRepository;

    private final AuditWriteService auditWriter;

    private final LifecycleEventService lifecycleEvents;

    private final EntityManager entityManager;

    private final ScheduleResumptionCalculator resumptionCalculator;

    public ScheduleService(
            LifecycleEventService lifecycleEvents,
            JobScheduleRepository scheduleRepository,
            AppUserRepository userRepository,
            AuditWriteService auditWriter,
            EntityManager entityManager,
            ScheduleResumptionCalculator resumptionCalculator
    ) {

        this.scheduleRepository = scheduleRepository;
        this.userRepository = userRepository;
        this.auditWriter = auditWriter;
        this.lifecycleEvents = lifecycleEvents;
        this.entityManager = entityManager;
        this.resumptionCalculator = resumptionCalculator;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public ScheduleResponse create(
            Long jobId,
            ScheduleConfigRequest request
    ) {

        AppUser actor = requireLockedWriteActor();

        if (jobId == null || jobId <= 0) {

            throw ScheduleApiException.invalidQuery();
        }

        if (request == null) {

            throw ScheduleApiException.invalidConfiguration();
        }

        Job job = findJob(actor, jobId, true);

        requireNotArchived(job);

        JobSchedule schedule = new JobSchedule();

        schedule.setJobId(job.getId());
        schedule.setStatus(ScheduleStatus.PAUSED);
        schedule.setTotalRuns(0);

        applyConfiguration(schedule, request);

        JobSchedule saved =
                scheduleRepository.saveAndFlush(schedule);

        recordAudit(
                actor,
                saved,
                "SCHEDULE_CREATED",
                null,
                snapshot(saved)
        );

        return toResponse(saved);
    }

    @Transactional(readOnly = true)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR', 'VIEWER')")
    public ScheduleResponse getById(Long scheduleId) {

        AppUser actor = currentActor();

        JobSchedule schedule = findSchedule(scheduleId);

        findJob(actor, schedule.getJobId(), false);

        return toResponse(schedule);
    }

    @Transactional(readOnly = true)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR', 'VIEWER')")
    public SchedulePageResponse list(
            Long jobId,
            ScheduleStatus status,
            int page,
            int size
    ) {

        AppUser actor = currentActor();

        findJob(actor, jobId, false);

        if (page < 0 || page > 100000
                || size < 1 || size > 100) {

            throw ScheduleApiException.invalidQuery();
        }

        PageRequest pageable = PageRequest.of(
                page,
                size,
                Sort.by(Sort.Direction.DESC, "id")
        );

        Page<JobSchedule> schedules = status == null
                ? scheduleRepository.findByJobId(
                        jobId, pageable
                )
                : scheduleRepository.findByJobIdAndStatus(
                        jobId, status, pageable
                );

        return new SchedulePageResponse(
                schedules.getContent()
                        .stream()
                        .map(ScheduleService::toResponse)
                        .toList(),
                schedules.getNumber(),
                schedules.getSize(),
                schedules.getTotalElements(),
                schedules.getTotalPages(),
                schedules.isFirst(),
                schedules.isLast()
        );
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public ScheduleResponse update(
            Long scheduleId,
            UpdateScheduleRequest request
    ) {

        AppUser actor = requireLockedWriteActor();

        if (request == null

                || request.configuration() == null) {

            throw ScheduleApiException.invalidQuery();
        }

        requireValidIdentityAndVersion(
                scheduleId,
                request.expectedVersion()
        );

        JobSchedule schedule = findSchedule(scheduleId);

        Job job = findJob(
                actor, schedule.getJobId(), true
        );

        requireNotArchived(job);

        lockSchedule(job, schedule);

        requireVersion(
                schedule,
                request.expectedVersion()
        );

        if (schedule.getStatus() != ScheduleStatus.PAUSED
                || schedule.getTotalRuns() != 0) {

            throw ScheduleApiException.invalidTransition();
        }

        Map<String, Object> previous = snapshot(schedule);

        applyConfiguration(
                schedule,
                request.configuration()
        );

        JobSchedule updated =
                scheduleRepository.saveAndFlush(schedule);

        Map<String, Object> current = snapshot(updated);

        if (!previous.equals(current)) {

            recordAudit(
                    actor,
                    updated,
                    "SCHEDULE_UPDATED",
                    previous,
                    current
            );
        }

        return toResponse(updated);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    @PreAuthorize("hasAnyRole('ADMIN', 'OPERATOR')")
    public ScheduleResponse transition(
            Long scheduleId,
            String action,
            ScheduleLifecycleRequest request
    ) {

        AppUser actor = requireLockedWriteActor();

        if (request == null || action == null) {

            throw ScheduleApiException.invalidQuery();
        }

        requireValidIdentityAndVersion(
                scheduleId,
                request.expectedVersion()
        );

        if (!"pause".equals(action)

                && !"resume".equals(action)

                && !"cancel".equals(action)) {

            throw ScheduleApiException.invalidTransition();
        }

        JobSchedule schedule = findSchedule(scheduleId);

        Job job = findJob(
                actor, schedule.getJobId(), true
        );

        lockSchedule(job, schedule);

        requireVersion(
                schedule,
                request.expectedVersion()
        );

        Map<String, Object> previous = snapshot(schedule);

        String auditAction;

        switch (action) {

            case "pause" -> {

                if (schedule.getStatus()
                        != ScheduleStatus.ACTIVE) {

                    throw ScheduleApiException.invalidTransition();
                }

                schedule.setStatus(ScheduleStatus.PAUSED);
                schedule.setNextRunAt(null);

                auditAction = "SCHEDULE_PAUSED";
            }

            case "resume" -> {

                if (schedule.getStatus()
                        != ScheduleStatus.PAUSED) {

                    throw ScheduleApiException.invalidTransition();
                }

                if (job.getStatus() != JobStatus.ACTIVE) {

                    throw ScheduleApiException.invalidJobStatus();
                }

                var decision = resumptionCalculator.calculate(
                        schedule,
                        Instant.now()
                                .truncatedTo(ChronoUnit.MICROS)
                );

                if (decision.outcome()
                        == IntervalScheduleCalculator.Outcome.EXHAUSTED) {

                    throw ScheduleApiException.noFutureOccurrence();
                }

                schedule.setStatus(ScheduleStatus.ACTIVE);

                schedule.setNextRunAt(
                        decision.nextRunAt()
                );

                auditAction = "SCHEDULE_RESUMED";
            }

            case "cancel" -> {

                if (schedule.getStatus() != ScheduleStatus.ACTIVE
                        && schedule.getStatus()
                            != ScheduleStatus.PAUSED) {

                    throw ScheduleApiException.invalidTransition();
                }

                schedule.setStatus(ScheduleStatus.CANCELLED);
                schedule.setNextRunAt(null);

                auditAction = "SCHEDULE_CANCELLED";
            }

            default ->
                    throw ScheduleApiException.invalidTransition();
        }

        JobSchedule updated =
                scheduleRepository.saveAndFlush(schedule);

        recordAudit(
                actor,
                updated,
                auditAction,
                previous,
                snapshot(updated)
        );

        return toResponse(updated);
    }

    private void requireValidIdentityAndVersion(
            Long scheduleId,
            Long expectedVersion
    ) {

        if (scheduleId == null

                || scheduleId <= 0

                || expectedVersion == null

                || expectedVersion < 0) {

            throw ScheduleApiException.invalidQuery();
        }
    }

    private AppUser currentActor() {

        var authentication = SecurityContextHolder
                .getContext()
                .getAuthentication();

        if (!(authentication
                instanceof JwtAuthenticationToken jwt)
                || !jwt.isAuthenticated()) {

            throw ScheduleApiException.forbidden();
        }

        Long userId;

        try {

            userId = Long.valueOf(
                    jwt.getToken().getSubject()
            );

        } catch (NumberFormatException exception) {

            throw ScheduleApiException.forbidden();
        }

        return userRepository.findById(userId)
                .filter(AppUser::isEnabled)
                .orElseThrow(
                        ScheduleApiException::forbidden
                );
    }

    /**
     * Retain the authenticated account lock until the
     * complete schedule operation commits or rolls back.
     */
    private AppUser requireLockedWriteActor() {

        AppUser actor = currentActor();

        try {

            entityManager.refresh(
                    actor,
                    LockModeType.PESSIMISTIC_READ
            );

        } catch (EntityNotFoundException exception) {

            throw ScheduleApiException.forbidden();
        }

        if (!actor.isEnabled()) {

            throw ScheduleApiException.forbidden();
        }

        requireWritePermission(actor);

        return actor;
    }

    private void requireWritePermission(AppUser actor) {

        if (actor.getRole() != UserRole.ADMIN
                && actor.getRole() != UserRole.OPERATOR) {

            throw ScheduleApiException.forbidden();
        }
    }

    private Job findJob(
            AppUser actor,
            Long jobId,
            boolean lock
    ) {

        Job job = lock
                ? entityManager.find(
                        Job.class,
                        jobId,
                        LockModeType.PESSIMISTIC_WRITE
                )
                : entityManager.find(
                        Job.class,
                        jobId
                );

        if (lock && job != null) {

            try {

                entityManager.refresh(
                        job,
                        LockModeType.PESSIMISTIC_WRITE
                );

            } catch (EntityNotFoundException exception) {

                throw ScheduleApiException.jobNotFound();
            }
        }

        if (job == null
                || (actor.getRole() != UserRole.ADMIN
                    && !actor.getId().equals(
                            job.getCreatedBy()
                    ))) {

            throw ScheduleApiException.jobNotFound();
        }

        return job;
    }

    private void lockSchedule(
            Job job,
            JobSchedule schedule
    ) {

        try {

            entityManager.refresh(
                    schedule,
                    LockModeType.PESSIMISTIC_WRITE
            );

        } catch (EntityNotFoundException exception) {

            throw ScheduleApiException.notFound();
        }

        if (!Objects.equals(
                job.getId(),
                schedule.getJobId()
        )) {

            throw ScheduleApiException.notFound();
        }
    }

    private JobSchedule findSchedule(Long scheduleId) {

        return scheduleRepository
                .findById(scheduleId)
                .orElseThrow(
                        ScheduleApiException::notFound
                );
    }

    private void requireNotArchived(Job job) {

        if (job.getStatus() == JobStatus.ARCHIVED) {

            throw ScheduleApiException.invalidJobStatus();
        }
    }

    private void requireVersion(
            JobSchedule schedule,
            Long expectedVersion
    ) {

        if (!Objects.equals(
                schedule.getVersion(),
                expectedVersion
        )) {

            throw ScheduleApiException.staleVersion();
        }
    }

    private Instant normalizeDate(Instant date) {

        if (date == null) {
            return null;
        }

        if (date.isBefore(MIN_DATE)
                || date.isAfter(MAX_DATE)) {

            throw ScheduleApiException.invalidConfiguration();
        }

        return date.truncatedTo(ChronoUnit.MICROS);
    }

    private void applyConfiguration(
            JobSchedule schedule,
            ScheduleConfigRequest request
    ) {

        Instant start = normalizeDate(request.startAt());

        Instant end = normalizeDate(request.endAt());

        if (start == null
                || (end != null && !end.isAfter(start))) {

            throw ScheduleApiException.invalidConfiguration();
        }

        schedule.setScheduleType(request.scheduleType());

        schedule.setCronExpression(
                request.cronExpression() == null
                        ? null
                        : request.cronExpression().trim()
        );

        schedule.setIntervalSeconds(
                request.intervalSeconds()
        );

        schedule.setTimezone(request.timezone());
        schedule.setStartAt(start);
        schedule.setEndAt(end);
        schedule.setMaxRuns(request.maxRuns());

        schedule.setNextRunAt(null);
    }

    private static String timestamp(Instant value) {

        return value == null
                ? null
                : value.toString();
    }

    private static Map<String, Object> snapshot(
            JobSchedule schedule
    ) {

        Map<String, Object> state = new LinkedHashMap<>();

        state.put("jobId", schedule.getJobId());
        state.put("scheduleType",
                schedule.getScheduleType().name());
        state.put("status", schedule.getStatus().name());
        state.put("timezone", schedule.getTimezone());
        state.put("cronExpression", schedule.getCronExpression());
        state.put("intervalSeconds", schedule.getIntervalSeconds());
        state.put("startAt", timestamp(schedule.getStartAt()));
        state.put("endAt", timestamp(schedule.getEndAt()));
        state.put("nextRunAt", timestamp(schedule.getNextRunAt()));
        state.put("totalRuns", schedule.getTotalRuns());
        state.put("maxRuns", schedule.getMaxRuns());
        state.put("version", schedule.getVersion());

        return state;
    }

    private void recordAudit(
            AppUser actor,
            JobSchedule schedule,
            String action,
            Map<String, Object> previous,
            Map<String, Object> current
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.USER);
        audit.setActorUserId(actor.getId());
        audit.setActorIdentifier("user:" + actor.getId());

        audit.setAction(action);
        audit.setResourceType("SCHEDULE");
        audit.setResourceId(schedule.getId().toString());

        audit.setOutcome(AuditOutcome.SUCCESS);
        audit.setDescription("Schedule management operation");

        audit.setPreviousState(previous);
        audit.setNewState(current);

        audit.setMetadata(
                Map.of("jobId", schedule.getJobId())
        );

        auditWriter.append(audit);

        lifecycleEvents.appendSchedule(
                EventType.valueOf(action),
                schedule,
                Instant.now()
        );
    }

    private static ScheduleResponse toResponse(
            JobSchedule schedule
    ) {

        return new ScheduleResponse(
                schedule.getId(),
                schedule.getJobId(),
                schedule.getScheduleType(),
                schedule.getStatus(),
                schedule.getCronExpression(),
                schedule.getIntervalSeconds(),
                schedule.getTimezone(),
                schedule.getStartAt(),
                schedule.getEndAt(),
                schedule.getNextRunAt(),
                schedule.getLastRunAt(),
                schedule.getTotalRuns(),
                schedule.getMaxRuns(),
                schedule.getCreatedAt(),
                schedule.getUpdatedAt(),
                schedule.getVersion()
        );
    }
}
