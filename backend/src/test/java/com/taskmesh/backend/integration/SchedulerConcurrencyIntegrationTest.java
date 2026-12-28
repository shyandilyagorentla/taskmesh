package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.JobSchedule;
import com.taskmesh.backend.schedule.*;
import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.Test;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import org.springframework.http.MediaType;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.sql.SQLException;

import org.springframework.beans.factory.annotation.Autowired;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@ActiveProfiles("test")
class SchedulerConcurrencyIntegrationTest
        extends SchedulerRegressionSupport {


    @Autowired
    private PlatformTransactionManager scheduleTransactionManager;

    @Autowired
    private ScheduleService scheduleService;

    private TransactionTemplate scheduleTransaction() {

        var transaction = new TransactionTemplate(
                scheduleTransactionManager
        );

        transaction.setPropagationBehavior(
                TransactionDefinition.PROPAGATION_REQUIRES_NEW
        );

        transaction.setIsolationLevel(
                TransactionDefinition.ISOLATION_READ_COMMITTED
        );

        transaction.setTimeout(30);

        return transaction;
    }

    private void configureScheduleTimeouts() {

        assertEquals(
                "taskmesh_test",

                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        jdbcTemplate.execute(
                "SET LOCAL lock_timeout = '15s'"
        );

        jdbcTemplate.execute(
                "SET LOCAL statement_timeout = '20s'"
        );
    }

    private void awaitScheduleLatch(CountDownLatch latch) {

        try {

            assertTrue(
                    latch.await(20, TimeUnit.SECONDS),
                    "Timed out waiting for schedule transaction"
            );

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new AssertionError(exception);
        }
    }

    private String transitionAsScheduleOwner(
            Long scheduleId,
            String action,
            long version
    ) {

        var previous =
                SecurityContextHolder.getContext();

        Jwt jwt = Jwt.withTokenValue(
                        "schedule-concurrency-test"
                )
                .header("alg", "none")
                .subject(actor.getId().toString())
                .build();

        var authentication =
                new JwtAuthenticationToken(
                        jwt,
                        List.of(
                                new SimpleGrantedAuthority(
                                        "ROLE_" + actor.getRole().name()
                                )
                        )
                );

        var context =
                SecurityContextHolder.createEmptyContext();

        context.setAuthentication(authentication);

        SecurityContextHolder.setContext(context);

        try {

            return scheduleService.transition(
                    scheduleId,
                    action,

                    new ScheduleDtos.ScheduleLifecycleRequest(
                            version
                    )
            ).status().name();

        } finally {

            SecurityContextHolder.setContext(previous);
        }
    }

    /*
     * The first transaction completes its operation
     * but retains all database locks.
     *
     * The second transaction must demonstrably block
     * on the first before it is released.
     */

    private List<String> orderedScheduleRace(
            Supplier<String> first,
            Supplier<String> second,
            boolean rollbackFirst
    ) throws Exception {

        var firstReady = new CountDownLatch(1);
        var secondReady = new CountDownLatch(1);
        var releaseFirst = new CountDownLatch(1);

        var firstPid = new AtomicInteger();
        var secondPid = new AtomicInteger();

        var pool = Executors.newFixedThreadPool(2);

        try {

            Future<String> firstResult = pool.submit(
                    () -> scheduleTransaction().execute(
                            transaction -> {

                                configureScheduleTimeouts();

                                firstPid.set(
                                        jdbcTemplate.queryForObject(
                                                "SELECT pg_backend_pid()",
                                                Integer.class
                                        )
                                );

                                String result = first.get();

                                firstReady.countDown();

                                awaitScheduleLatch(
                                        releaseFirst
                                );

                                if (rollbackFirst) {

                                    transaction.setRollbackOnly();
                                }

                                return result;
                            }
                    )
            );

            assertTrue(
                    firstReady.await(10, TimeUnit.SECONDS)
            );

            Future<String> secondResult = pool.submit(
                    () -> {

                        try {

                            return scheduleTransaction().execute(
                                    transaction -> {

                                        configureScheduleTimeouts();

                                        secondPid.set(
                                                jdbcTemplate.queryForObject(
                                                        "SELECT pg_backend_pid()",
                                                        Integer.class
                                                )
                                        );

                                        secondReady.countDown();

                                        return second.get();
                                    }
                            );

                        } catch (ScheduleApiException exception) {

                            return exception.getErrorCode();
                        }
                    }
            );

            assertTrue(
                    secondReady.await(10, TimeUnit.SECONDS)
            );

            assertNotEquals(
                    firstPid.get(),
                    secondPid.get()
            );

            long deadline = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(8);

            boolean blocked = false;

            while (System.nanoTime() < deadline) {

                blocked = Boolean.TRUE.equals(
                        jdbcTemplate.queryForObject(
                                """
                                SELECT ? = ANY(
                                    pg_blocking_pids(?)
                                )
                                """,

                                Boolean.class,

                                firstPid.get(),

                                secondPid.get()
                        )
                );

                if (blocked) {
                    break;
                }

                if (secondResult.isDone()) {

                    fail(
                            "Second transaction completed "
                            + "without blocking: "
                            + secondResult.get()
                    );
                }

                Thread.sleep(20);
            }

            assertTrue(
                    blocked,

                    "Expected real PostgreSQL lock contention"
            );

            releaseFirst.countDown();

            return List.of(
                    firstResult.get(25, TimeUnit.SECONDS),
                    secondResult.get(25, TimeUnit.SECONDS)
            );

        } finally {

            releaseFirst.countDown();

            pool.shutdownNow();

            assertTrue(
                    pool.awaitTermination(
                            30,
                            TimeUnit.SECONDS
                    )
            );
        }
    }

    private long scheduleUserAuditCount(
            JobSchedule schedule,
            String action
    ) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs

                WHERE resource_type = 'SCHEDULE'
                  AND resource_id = ?
                  AND actor_type = 'USER'
                  AND actor_user_id = ?
                  AND action = ?
                  AND outcome = 'SUCCESS'
                """,

                Long.class,

                schedule.getId().toString(),

                actor.getId(),

                action
        );
    }

    private long scheduleEventCount(
            JobSchedule schedule,
            String action
    ) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM outbox_events

                WHERE aggregate_type = 'SCHEDULE'
                  AND aggregate_id = ?
                  AND event_type = ?
                """,

                Long.class,

                schedule.getId().toString(),

                action
        );
    }

    private List<String> schedulePersistenceSnapshot(
            JobSchedule schedule
    ) {

        String id = schedule.getId().toString();

        return List.of(

                jdbcTemplate.queryForObject(
                        """
                        SELECT to_jsonb(s)::text
                        FROM job_schedules s
                        WHERE id = ?
                        """,
                        String.class,
                        schedule.getId()
                ),

                jdbcTemplate.queryForObject(
                        """
                        SELECT COALESCE(
                            jsonb_agg(
                                to_jsonb(a) ORDER BY a.id
                            ),
                            '[]'::jsonb
                        )::text
                        FROM audit_logs a
                        WHERE resource_type = 'SCHEDULE'
                          AND resource_id = ?
                        """,
                        String.class,
                        id
                ),

                jdbcTemplate.queryForObject(
                        """
                        SELECT COALESCE(
                            jsonb_agg(
                                to_jsonb(o) ORDER BY o.id
                            ),
                            '[]'::jsonb
                        )::text
                        FROM outbox_events o
                        WHERE aggregate_type = 'SCHEDULE'
                          AND aggregate_id = ?
                        """,
                        String.class,
                        id
                ),

                jdbcTemplate.queryForObject(
                        """
                        SELECT COALESCE(
                            jsonb_agg(
                                to_jsonb(e) ORDER BY e.id
                            ),
                            '[]'::jsonb
                        )::text
                        FROM job_executions e
                        WHERE schedule_id = ?
                        """,
                        String.class,
                        schedule.getId()
                )
        );
    }

    private void assertScheduleCommandCommitted(
            JobSchedule schedule,
            long originalVersion,
            String action
    ) {

        var persisted = reloadSchedule(
                schedule.getId()
        );

        boolean pause = action.equals("pause");

        assertEquals(
                pause
                        ? ScheduleStatus.PAUSED
                        : ScheduleStatus.ACTIVE,

                persisted.getStatus()
        );

        assertEquals(
                originalVersion + 1,

                persisted.getVersion().longValue()
        );

        if (pause) {

            assertNull(persisted.getNextRunAt());

        } else {

            assertEquals(
                    START,
                    persisted.getNextRunAt()
            );
        }

        String event = pause

                ? "SCHEDULE_PAUSED"

                : "SCHEDULE_RESUMED";

        assertEquals(
                1L,
                scheduleUserAuditCount(schedule, event)
        );

        assertEquals(
                1L,
                scheduleEventCount(schedule, event)
        );
    }

    private JobSchedule createCommandSchedule(
            boolean paused
    ) {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.FIXED_RATE
        );

        if (paused) {

            schedule.setStatus(
                    ScheduleStatus.PAUSED
            );

            schedule.setNextRunAt(null);

            schedule = scheduleRepository.saveAndFlush(
                    schedule
            );
        }

        JobSchedule persisted = reloadSchedule(
                schedule.getId()
        );

        assertEquals(
                schedule.getVersion(),
                persisted.getVersion()
        );

        assertEquals(
                paused
                        ? ScheduleStatus.PAUSED
                        : ScheduleStatus.ACTIVE,

                persisted.getStatus()
        );

        if (paused) {

            assertNull(persisted.getNextRunAt());
        }

        return persisted;
    }

    private void verifyPauseGenerationRace(
            boolean pauseFirst
    ) throws Exception {

        var schedule = createCommandSchedule(false);

        long version = schedule.getVersion();

        Supplier<String> pause =
                () -> transitionAsScheduleOwner(
                        schedule.getId(),
                        "pause",
                        version
                );

        Supplier<String> generation =
                () -> generator.generate(
                        schedule.getJobId(),
                        schedule.getId(),
                        START
                ).name();

        var results = orderedScheduleRace(
                pauseFirst ? pause : generation,

                pauseFirst ? generation : pause,

                false
        );

        var persisted = reloadSchedule(
                schedule.getId()
        );

        if (pauseFirst) {

            assertEquals(
                    List.of("PAUSED", "SKIPPED"),
                    results
            );

            assertScheduleCommandCommitted(
                    schedule,
                    version,
                    "pause"
            );

            assertEquals(
                    0L,
                    persisted.getTotalRuns()
            );

            assertEquals(
                    0L,

                    executionRepository.countByJobId(
                            schedule.getJobId()
                    )
            );

        } else {

            assertEquals(
                    List.of(
                            "CREATED",
                            "SCHEDULE_VERSION_CONFLICT"
                    ),
                    results
            );

            assertEquals(
                    ScheduleStatus.ACTIVE,
                    persisted.getStatus()
            );

            assertEquals(
                    version + 1,
                    persisted.getVersion().longValue()
            );

            assertEquals(
                    1L,
                    persisted.getTotalRuns()
            );

            assertEquals(
                    START.plusSeconds(60),
                    persisted.getNextRunAt()
            );

            assertEquals(
                    1L,

                    executionRepository.countByJobId(
                            schedule.getJobId()
                    )
            );

            assertEquals(
                    0L,

                    scheduleUserAuditCount(
                            schedule,
                            "SCHEDULE_PAUSED"
                    )
            );

            assertEquals(
                    0L,

                    scheduleEventCount(
                            schedule,
                            "SCHEDULE_PAUSED"
                    )
            );
        }
    }


    private String pauseParentJob(
            long jobId,
            long expectedVersion
    ) {

        try {

            mockMvc.perform(
                    post("/api/jobs/{id}/pause", jobId)
                            .header(
                                    "Authorization",
                                    "Bearer " + accessToken
                            )
                            .contentType(
                                    MediaType.APPLICATION_JSON
                            )
                            .content(
                                    """
                                    {"expectedVersion": %d}
                                    """.formatted(
                                            expectedVersion
                                    )
                            )
            )
                    .andExpect(status().isOk())
                    .andExpect(
                            jsonPath("$.status")
                                    .value("PAUSED")
                    );

            return "PAUSED";

        } catch (Exception exception) {

            throw new IllegalStateException(
                    "Parent job pause failed",
                    exception
            );
        }
    }

    private void verifyParentPauseGenerationRace(
            boolean pauseFirst,
            boolean rollbackFirst
    ) throws Exception {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.FIXED_RATE
        );

        long jobVersion = job.getVersion();

        long scheduleVersion = schedule.getVersion();

        var originalSchedule =
                schedulePersistenceSnapshot(schedule);

        Supplier<String> pause =
                () -> pauseParentJob(
                        job.getId(),
                        jobVersion
                );

        Supplier<String> generation =
                () -> generator.generate(
                        job.getId(),
                        schedule.getId(),
                        START
                ).name();

        var results = orderedScheduleRace(
                pauseFirst ? pause : generation,
                pauseFirst ? generation : pause,
                rollbackFirst
        );

        boolean paused =
                !(pauseFirst && rollbackFirst);

        boolean generated =
                !pauseFirst || rollbackFirst;

        if (pauseFirst) {

            assertEquals(
                    List.of(
                            "PAUSED",
                            generated
                                    ? "CREATED"
                                    : "SKIPPED"
                    ),

                    results
            );

        } else {

            assertEquals(
                    List.of("CREATED", "PAUSED"),
                    results
            );
        }

        // Verify the durable parent job state.

        var persistedJob =
                jdbcTemplate.queryForMap(
                        """
                        SELECT status, version
                        FROM jobs
                        WHERE id = ?
                        """,

                        job.getId()
                );

        assertEquals(
                paused ? "PAUSED" : "ACTIVE",

                persistedJob.get("status")
        );

        assertEquals(
                jobVersion + (paused ? 1 : 0),

                ((Number) persistedJob.get("version"))
                        .longValue()
        );

        // Verify the durable schedule state.

        var persistedSchedule =
                reloadSchedule(schedule.getId());

        assertEquals(
                ScheduleStatus.ACTIVE,
                persistedSchedule.getStatus()
        );

        assertEquals(
                scheduleVersion + (generated ? 1 : 0),

                persistedSchedule.getVersion()
                        .longValue()
        );

        assertEquals(
                generated ? 1L : 0L,

                persistedSchedule.getTotalRuns()
        );

        assertEquals(
                generated
                        ? START.plusSeconds(60)
                        : START,

                persistedSchedule.getNextRunAt()
        );

        assertEquals(
                generated ? 1L : 0L,

                executionRepository.countByJobId(
                        job.getId()
                )
        );

        if (generated) {

            var execution =
                    executionRepository
                            .findByScheduleIdAndScheduledAt(
                                    schedule.getId(),
                                    START
                            )
                            .orElseThrow();

            assertEquals(
                    TriggerType.SCHEDULED,
                    execution.getTriggerType()
            );

            assertEquals(
                    ExecutionStatus.SCHEDULED,
                    execution.getStatus()
            );

            assertEquals(
                    0,
                    execution.getAttemptCount()
            );

            assertEquals(
                    1L,

                    jdbcTemplate.queryForObject(
                            """
                            SELECT COUNT(*)
                            FROM audit_logs
                            WHERE resource_type = 'EXECUTION'
                              AND resource_id = ?
                              AND actor_type = 'SYSTEM'
                              AND action = 'EXECUTION_CREATED'
                            """,

                            Long.class,

                            execution.getExecutionId()
                                    .toString()
                    )
            );

            assertEquals(
                    1L,

                    jdbcTemplate.queryForObject(
                            """
                            SELECT COUNT(*)
                            FROM outbox_events
                            WHERE aggregate_type = 'EXECUTION'
                              AND aggregate_id = ?
                              AND event_type = 'EXECUTION_CREATED'
                            """,

                            Long.class,

                            execution.getExecutionId()
                                    .toString()
                    )
            );

        } else {

            assertEquals(
                    originalSchedule,

                    schedulePersistenceSnapshot(
                            schedule
                    )
            );
        }

        assertEquals(
                paused ? 1L : 0L,

                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE resource_type = 'JOB'
                          AND resource_id = ?
                          AND action = 'JOB_PAUSED'
                        """,

                        Long.class,

                        job.getId().toString()
                )
        );

        assertEquals(
                paused ? 1L : 0L,

                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM outbox_events
                        WHERE aggregate_type = 'JOB'
                          AND aggregate_id = ?
                          AND event_type = 'JOB_PAUSED'
                        """,

                        Long.class,

                        job.getId().toString()
                )
        );

        /*
         * A paused parent blocks the next occurrence
         * without altering the active schedule.
         */

        if (paused) {

            var before =
                    schedulePersistenceSnapshot(
                            schedule
                    );

            assertEquals(
                    ScheduledExecutionGenerator
                            .Result.SKIPPED,

                    generator.generate(
                            job.getId(),
                            schedule.getId(),
                            START.plusSeconds(60)
                    )
            );

            assertEquals(
                    before,

                    schedulePersistenceSnapshot(
                            schedule
                    )
            );
        }
    }

    @Test
    void shouldBlockScheduledGenerationAfterParentJobPauseCommits()
            throws Exception {

        verifyParentPauseGenerationRace(
                true,
                false
        );
    }

    @Test
    void shouldAllowScheduledGenerationAfterParentJobPauseRollsBack()
            throws Exception {

        verifyParentPauseGenerationRace(
                true,
                true
        );
    }

    @Test
    void shouldPreserveScheduledExecutionWhenParentJobPauseFollowsGeneration()
            throws Exception {

        verifyParentPauseGenerationRace(
                false,
                false
        );
    }

    @Test
    void shouldBlockGenerationAfterConcurrentPause()
            throws Exception {

        verifyPauseGenerationRace(true);
    }

    @Test
    void shouldRejectStalePauseAfterConcurrentGeneration()
            throws Exception {

        verifyPauseGenerationRace(false);
    }

    @Test
    void shouldSerializeConcurrentScheduleResumption()
            throws Exception {

        var schedule = createCommandSchedule(true);

        long version = schedule.getVersion();

        Supplier<String> resume =
                () -> transitionAsScheduleOwner(
                        schedule.getId(),
                        "resume",
                        version
                );

        assertEquals(
                List.of(
                        "ACTIVE",
                        "SCHEDULE_VERSION_CONFLICT"
                ),

                orderedScheduleRace(
                        resume,
                        resume,
                        false
                )
        );

        assertScheduleCommandCommitted(
                schedule,
                version,
                "resume"
        );

        assertEquals(
                0L,

                executionRepository.countByJobId(
                        schedule.getJobId()
                )
        );
    }

    @Test
    void shouldAllowWaitingPauseAfterFirstTransactionRollback()
            throws Exception {

        var schedule = createCommandSchedule(false);

        long version = schedule.getVersion();

        Supplier<String> pause =
                () -> transitionAsScheduleOwner(
                        schedule.getId(),
                        "pause",
                        version
                );

        assertEquals(
                List.of("PAUSED", "PAUSED"),

                orderedScheduleRace(
                        pause,
                        pause,
                        true
                )
        );

        assertScheduleCommandCommitted(
                schedule,
                version,
                "pause"
        );

        assertEquals(
                0L,

                executionRepository.countByJobId(
                        schedule.getJobId()
                )
        );
    }

    private void verifyScheduleAccountRace(
            boolean commandFirst,
            boolean demotion
    ) throws Exception {

        var schedule = createCommandSchedule(demotion);

        long version = schedule.getVersion();

        String action = demotion

                ? "resume"

                : "pause";

        String expected = demotion

                ? "ACTIVE"

                : "PAUSED";

        var before = schedulePersistenceSnapshot(
                schedule
        );

        Long actorId = actor.getId();

        Supplier<String> command =
                () -> transitionAsScheduleOwner(
                        schedule.getId(),
                        action,
                        version
                );

        Supplier<String> changeAccount = () -> {

            String sql = demotion

                    ? """
                      UPDATE app_users
                      SET role = 'VIEWER',
                          version = version + 1
                      WHERE id = ?
                      """

                    : """
                      UPDATE app_users
                      SET enabled = FALSE,
                          version = version + 1
                      WHERE id = ?
                      """;

            assertEquals(
                    1,

                    jdbcTemplate.update(
                            sql,
                            actorId
                    )
            );

            return "ACCOUNT_CHANGED";
        };

        var results = orderedScheduleRace(
                commandFirst ? command : changeAccount,

                commandFirst ? changeAccount : command,

                false
        );

        if (commandFirst) {

            assertEquals(
                    List.of(
                            expected,
                            "ACCOUNT_CHANGED"
                    ),

                    results
            );

            assertScheduleCommandCommitted(
                    schedule,
                    version,
                    action
            );

        } else {

            assertEquals(
                    List.of(
                            "ACCOUNT_CHANGED",
                            "SCHEDULE_ACCESS_DENIED"
                    ),

                    results
            );

            assertEquals(
                    before,

                    schedulePersistenceSnapshot(
                            schedule
                    )
            );
        }

        if (demotion) {

            assertEquals(
                    "VIEWER",

                    jdbcTemplate.queryForObject(
                            """
                            SELECT role
                            FROM app_users
                            WHERE id = ?
                            """,

                            String.class,

                            actorId
                    )
            );

        } else {

            assertEquals(
                    Boolean.FALSE,

                    jdbcTemplate.queryForObject(
                            """
                            SELECT enabled
                            FROM app_users
                            WHERE id = ?
                            """,

                            Boolean.class,

                            actorId
                    )
            );
        }

        // An old JWT authority must not permit a
        // further operation after the account change.

        var rejected = assertThrows(
                ScheduleApiException.class,

                () -> transitionAsScheduleOwner(
                        schedule.getId(),

                        commandFirst

                                ? (demotion ? "pause" : "resume")

                                : action,

                        reloadSchedule(
                                schedule.getId()
                        ).getVersion()
                )
        );

        assertEquals(
                "SCHEDULE_ACCESS_DENIED",

                rejected.getErrorCode()
        );
    }

    @Test
    void shouldRejectPauseAfterConcurrentAccountDeactivation()
            throws Exception {

        verifyScheduleAccountRace(false, false);
    }

    @Test
    void shouldCommitPauseBeforeWaitingAccountDeactivation()
            throws Exception {

        verifyScheduleAccountRace(true, false);
    }

    @Test
    void shouldRejectResumeAfterConcurrentRoleDemotion()
            throws Exception {

        verifyScheduleAccountRace(false, true);
    }

    @Test
    void shouldCommitResumeBeforeWaitingRoleDemotion()
            throws Exception {

        verifyScheduleAccountRace(true, true);
    }

    private void verifySchedulePersistenceRollback(
            boolean resume,
            boolean auditFailure
    ) {

        var schedule = createCommandSchedule(resume);

        long version = schedule.getVersion();

        String action = resume ? "resume" : "pause";

        String event = resume

                ? "SCHEDULE_RESUMED"

                : "SCHEDULE_PAUSED";

        String table = auditFailure

                ? "audit_logs"

                : "outbox_events";

        String constraintName =
                "chk_test_schedule_"

                + UUID.randomUUID()
                        .toString()
                        .replace("-", "");

        String predicate = auditFailure

                ? """
                  resource_type <> 'SCHEDULE'
                  OR resource_id <> '%s'
                  OR action <> '%s'
                  """.formatted(
                        schedule.getId(),
                        event
                )

                : """
                  aggregate_type <> 'SCHEDULE'
                  OR aggregate_id <> '%s'
                  OR event_type <> '%s'
                  """.formatted(
                        schedule.getId(),
                        event
                );

        var before = schedulePersistenceSnapshot(
                schedule
        );

        RuntimeException failure = assertThrows(
                RuntimeException.class,

                () -> scheduleTransaction().executeWithoutResult(
                        transaction -> {

                            configureScheduleTimeouts();

                            jdbcTemplate.execute(
                                    """
                                    ALTER TABLE %s
                                    ADD CONSTRAINT %s
                                    CHECK (%s) NOT VALID
                                    """.formatted(
                                            table,
                                            constraintName,
                                            predicate
                                    )
                            );

                            transitionAsScheduleOwner(
                                    schedule.getId(),
                                    action,
                                    version
                            );
                        }
                )
        );

        boolean intendedFailure = false;

        for (Throwable cause = failure;

             cause != null;

             cause = cause.getCause()) {

            if (cause instanceof SQLException sql

                    && "23514".equals(sql.getSQLState())

                    && sql.getMessage() != null

                    && sql.getMessage().contains(
                            constraintName
                    )) {

                intendedFailure = true;

                break;
            }
        }

        assertTrue(
                intendedFailure,

                "Expected PostgreSQL CHECK constraint failure: "
                + constraintName
                + "; actual: "
                + failure
        );

        // Temporary DDL and all mutations must roll back.

        assertEquals(
                0L,

                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM pg_constraint
                        WHERE conname = ?
                        """,

                        Long.class,

                        constraintName
                )
        );

        assertEquals(
                before,

                schedulePersistenceSnapshot(
                        schedule
                )
        );

        assertEquals(
                version,

                reloadSchedule(
                        schedule.getId()
                ).getVersion().longValue()
        );

        assertEquals(
                0L,
                scheduleUserAuditCount(schedule, event)
        );

        assertEquals(
                0L,
                scheduleEventCount(schedule, event)
        );

        // Original version must remain reusable.

        assertEquals(
                resume ? "ACTIVE" : "PAUSED",

                transitionAsScheduleOwner(
                        schedule.getId(),
                        action,
                        version
                )
        );

        assertScheduleCommandCommitted(
                schedule,
                version,
                action
        );

        assertEquals(
                0L,

                executionRepository.countByJobId(
                        schedule.getJobId()
                )
        );
    }

    @Test
    void shouldRollbackSchedulePauseWhenAuditPersistenceFails() {

        verifySchedulePersistenceRollback(
                false,
                true
        );
    }

    @Test
    void shouldRollbackSchedulePauseWhenOutboxPersistenceFails() {

        verifySchedulePersistenceRollback(
                false,
                false
        );
    }

    @Test
    void shouldRollbackScheduleResumeWhenAuditPersistenceFails() {

        verifySchedulePersistenceRollback(
                true,
                true
        );
    }

    @Test
    void shouldRollbackScheduleResumeWhenOutboxPersistenceFails() {

        verifySchedulePersistenceRollback(
                true,
                false
        );
    }


    private <T> List<T> race(Callable<T> operation)
            throws Exception {

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        Callable<T> concurrentOperation = () -> {

            ready.countDown();

            assertTrue(
                    start.await(10, TimeUnit.SECONDS)
            );

            return operation.call();
        };

        try {

            Future<T> first =
                    executor.submit(concurrentOperation);

            Future<T> second =
                    executor.submit(concurrentOperation);

            assertTrue(
                    ready.await(10, TimeUnit.SECONDS)
            );

            start.countDown();

            return List.of(
                    first.get(30, TimeUnit.SECONDS),
                    second.get(30, TimeUnit.SECONDS)
            );

        } finally {

            start.countDown();
            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            30, TimeUnit.SECONDS
                    )
            );
        }
    }

    @Test
    void shouldGenerateOnlyOneOccurrenceAcrossConcurrentRequests()
            throws Exception {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.ONE_TIME
        );

        var results = race(
                () -> generate(schedule)
        );

        assertEquals(
                1L,
                results.stream()
                        .filter(result ->
                                result ==
                                ScheduledExecutionGenerator.Result.CREATED)
                        .count()
        );

        assertEquals(
                1L,
                results.stream()
                        .filter(result ->
                                result ==
                                ScheduledExecutionGenerator.Result.SKIPPED)
                        .count()
        );

        assertEquals(
                1L,
                executionRepository.countByJobId(job.getId())
        );

        var persisted = reloadSchedule(schedule.getId());

        assertEquals(1L, persisted.getTotalRuns());

        assertEquals(
                ScheduleStatus.COMPLETED,
                persisted.getStatus()
        );

        assertNull(persisted.getNextRunAt());

        Long audits = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_type = 'SYSTEM'
                  AND action = 'EXECUTION_CREATED'
                  AND metadata ->> 'scheduleId' = ?
                """,
                Long.class,
                schedule.getId().toString()
        );

        assertEquals(1L, audits);
    }

    @Test
    void shouldReconcileFixedDelayOnlyOnceUnderConcurrency()
            throws Exception {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.FIXED_DELAY
        );

        assertEquals(
                ScheduledExecutionGenerator.Result.CREATED,
                generate(schedule)
        );

        finishExecution(
                schedule,
                START.plusSeconds(30)
        );

        long version = reloadSchedule(
                schedule.getId()
        ).getVersion();

        var results = race(
                () -> completionService.reconcile(
                        job.getId(),
                        schedule.getId()
                )
        );

        assertEquals(
                1L,
                results.stream()
                        .filter(result ->
                                result ==
                                FixedDelayCompletionService.Result
                                        .NEXT_RUN_SCHEDULED)
                        .count()
        );

        assertEquals(
                1L,
                results.stream()
                        .filter(result ->
                                result ==
                                FixedDelayCompletionService.Result.SKIPPED)
                        .count()
        );

        var persisted = reloadSchedule(schedule.getId());

        assertEquals(
                START.plusSeconds(90),
                persisted.getNextRunAt()
        );

        assertEquals(version + 1, persisted.getVersion());
        assertEquals(1L, persisted.getTotalRuns());

        Long audits = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_type = 'SYSTEM'
                  AND action = 'SCHEDULE_CONTINUED'
                  AND resource_type = 'SCHEDULE'
                  AND resource_id = ?
                """,
                Long.class,
                schedule.getId().toString()
        );

        assertEquals(1L, audits);
    }

    @Test
    void shouldPollOnlyCompletedExecutionsWithinBatchLimit() {

        var job = createStoredJob(JobStatus.ACTIVE);

        var waiting = createSchedule(
                job, ScheduleType.FIXED_DELAY
        );

        var first = createSchedule(
                job, ScheduleType.FIXED_DELAY
        );

        var second = createSchedule(
                job, ScheduleType.FIXED_DELAY
        );

        for (var schedule : List.of(waiting, first, second)) {

            assertEquals(
                    ScheduledExecutionGenerator.Result.CREATED,
                    generate(schedule)
            );
        }

        finishExecution(first, START.plusSeconds(10));
        finishExecution(second, START.plusSeconds(20));

        var result = completionPolling.poll(1);

        assertEquals(1, result.discovered());
        assertEquals(1, result.continued());
        assertEquals(0, result.failed());

        assertEquals(
                START.plusSeconds(70),
                reloadSchedule(first.getId()).getNextRunAt()
        );

        assertNull(
                reloadSchedule(second.getId()).getNextRunAt()
        );

        result = completionPolling.poll(1);

        assertEquals(1, result.continued());

        assertEquals(
                START.plusSeconds(80),
                reloadSchedule(second.getId()).getNextRunAt()
        );

        assertNull(
                reloadSchedule(waiting.getId()).getNextRunAt()
        );

        assertEquals(
                0,
                completionPolling.poll(10).discovered()
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> completionPolling.poll(0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> completionPolling.poll(101)
        );
    }

    @Test
    void shouldResumeWaitingFixedDelayScheduleThroughApi()
            throws Exception {

        var job = createStoredJob(JobStatus.ACTIVE);

        var schedule = createSchedule(
                job,
                ScheduleType.FIXED_DELAY
        );

        assertEquals(
                ScheduledExecutionGenerator.Result.CREATED,
                generate(schedule)
        );

        long version = reloadSchedule(
                schedule.getId()
        ).getVersion();

        mockMvc.perform(
                post("/api/schedules/{id}/pause", schedule.getId())
                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(
                                """
                                {"expectedVersion": %d}
                                """.formatted(version)
                        )
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PAUSED"));

        mockMvc.perform(
                post("/api/schedules/{id}/resume", schedule.getId())
                        .header(
                                "Authorization",
                                "Bearer " + accessToken
                        )
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(
                                """
                                {"expectedVersion": %d}
                                """.formatted(version + 1)
                        )
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.nextRunAt").isEmpty())
                .andExpect(jsonPath("$.totalRuns").value(1));

        assertEquals(
                0,
                duePolling.poll(
                        START.plusSeconds(3600), 10
                ).created()
        );

        assertEquals(
                1L,
                executionRepository.countByJobId(job.getId())
        );

        finishExecution(
                schedule,
                START.plusSeconds(30)
        );

        assertEquals(
                1,
                completionPolling.poll(10).continued()
        );

        assertEquals(
                START.plusSeconds(90),
                reloadSchedule(schedule.getId()).getNextRunAt()
        );
    }

    @Test
    void shouldDisableAutomaticSchedulerInTestProfile() {

        assertTrue(
                applicationContext
                        .getBeansOfType(
                                SchedulePollingConfiguration.class
                        )
                        .isEmpty()
        );

        assertTrue(
                applicationContext
                        .getBeansOfType(
                                SchedulePollingConfiguration.PollingTask.class
                        )
                        .isEmpty()
        );
    }
}
