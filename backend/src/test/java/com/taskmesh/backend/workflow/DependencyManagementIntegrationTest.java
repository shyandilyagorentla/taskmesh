package com.taskmesh.backend.workflow;

import com.taskmesh.common.domain.DependencyType;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class DependencyManagementIntegrationTest {

    @Autowired
    private DependencyManagementService service;

    @Autowired
    private WorkflowCreationService creation;

    @Autowired
    private WorkflowRepository workflows;

    @Autowired
    private WorkflowQueryService queries;


    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private PlatformTransactionManager transactionManager;

    private final List<Long> userIds =
            new ArrayList<>();

    private final List<Long> jobIds =
            new ArrayList<>();

    private long operator;

    private long otherOperator;

    private long admin;

    private long viewer;

    private long disabledOperator;

    private long a;

    private long b;

    private long c;

    private long foreignJob;

    @BeforeEach
    void prepare() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        operator = createUser("OPERATOR", true);

        otherOperator =
                createUser("OPERATOR", true);

        admin = createUser("ADMIN", true);

        viewer = createUser("VIEWER", true);

        disabledOperator =
                createUser("OPERATOR", false);

        a = createJob(operator);

        b = createJob(operator);

        c = createJob(operator);

        foreignJob = createJob(otherOperator);

        authenticate(operator, "OPERATOR");
    }

    @AfterEach
    void cleanup() {

        SecurityContextHolder.clearContext();

        for (long userId : userIds) {

            jdbc.update(
                    """
                    DELETE FROM workflow_run_edges
                    WHERE run_id IN (
                        SELECT id FROM workflow_runs
                        WHERE requested_by = ?
                    )
                    """,
                    userId
            );

            jdbc.update(
                    """
                    DELETE FROM workflow_run_nodes
                    WHERE run_id IN (
                        SELECT id FROM workflow_runs
                        WHERE requested_by = ?
                    )
                    """,
                    userId
            );

            jdbc.update(
                    "DELETE FROM workflow_runs WHERE requested_by = ?",
                    userId
            );
        }

        for (long jobId : jobIds) {

            jdbc.update(
                    """
                    DELETE FROM job_dependencies
                    WHERE job_id = ?
                       OR depends_on_job_id = ?
                    """,
                    jobId,
                    jobId
            );
        }

        for (long jobId : jobIds) {

            jdbc.update(
                    "DELETE FROM jobs WHERE id = ?",
                    jobId
            );
        }

        for (long userId : userIds) {

            jdbc.update(
                    "DELETE FROM audit_logs WHERE actor_user_id = ?",
                    userId
            );

            jdbc.update(
                    "DELETE FROM app_users WHERE id = ?",
                    userId
            );
        }
    }

    private long createUser(
            String role,
            boolean enabled
    ) {

        Long id = jdbc.queryForObject(
                """
                INSERT INTO app_users (

                    email,

                    password_hash,

                    full_name,

                    role,

                    enabled

                )

                VALUES (?, ?, ?, ?, ?)

                RETURNING id
                """,

                Long.class,

                "phase13-graph-" + UUID.randomUUID()
                        + "@taskmesh.test",

                "test-only-password-hash",

                "Phase 13 Graph Test",

                role,

                enabled
        );

        assertNotNull(id);

        userIds.add(id);

        return id;
    }

    private long createJob(long owner) {

        Long id = jdbc.queryForObject(
                """
                INSERT INTO jobs (

                    created_by,

                    name,

                    job_type,

                    status,

                    payload

                )

                VALUES (

                    ?,

                    ?,

                    'SIMULATION',

                    'ACTIVE',

                    '{"durationMs":100}'::jsonb

                )

                RETURNING id
                """,

                Long.class,

                owner,

                "phase13-graph-" + UUID.randomUUID()
        );

        assertNotNull(id);

        jobIds.add(id);

        return id;
    }

    private static void authenticate(
            long userId,
            String role
    ) {

        Jwt jwt = Jwt.withTokenValue("integration-test")

                .header("alg", "none")

                .subject(Long.toString(userId))

                .build();

        var authentication =
                new JwtAuthenticationToken(

                        jwt,

                        List.of(
                                new SimpleGrantedAuthority(
                                        "ROLE_" + role
                                )
                        )
                );

        var context =
                SecurityContextHolder.createEmptyContext();

        context.setAuthentication(authentication);

        SecurityContextHolder.setContext(context);
    }

    private DependencyManagementService.Dependency add(
            long dependent,
            long prerequisite
    ) {

        return service.create(
                dependent,
                prerequisite,
                DependencyType.ON_SUCCESS,
                true
        );
    }

    private long relationshipCount(
            long dependent,
            long prerequisite
    ) {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)

                FROM job_dependencies

                WHERE job_id = ?

                  AND depends_on_job_id = ?
                """,

                Long.class,

                dependent,

                prerequisite
        );
    }

    @Test
    void shouldPersistAuthorizedDependency() {

        var dependency = add(b, a);

        assertTrue(dependency.id() > 0);

        assertEquals(b, dependency.jobId());

        assertEquals(a, dependency.dependsOnJobId());

        assertEquals(
                operator,
                dependency.createdBy()
        );

        assertEquals(
                DependencyType.ON_SUCCESS,
                dependency.dependencyType()
        );

        assertTrue(dependency.enabled());

        assertEquals(0, dependency.version());

        assertEquals(1, relationshipCount(b, a));
    }

    @Test
    void shouldRejectDuplicateDisabledRelationship() {

        service.create(
                b,
                a,
                DependencyType.ON_SUCCESS,
                false
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> add(b, a)
        );

        assertEquals(1, relationshipCount(b, a));
    }

    @Test
    void shouldRejectInvalidAndMissingEndpoints() {

        assertThrows(
                IllegalArgumentException.class,

                () -> add(a, a)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> add(0, a)
        );

        assertThrows(
                AccessDeniedException.class,

                () -> add(Long.MAX_VALUE, a)
        );

        assertEquals(0, relationshipCount(a, a));
    }

    @Test
    void shouldRejectDirectCycle() {

        add(b, a);

        var exception = assertThrows(
                IllegalArgumentException.class,

                () -> add(a, b)
        );

        assertTrue(
                exception.getMessage().contains("cycle")
        );

        assertEquals(1, relationshipCount(b, a));

        assertEquals(0, relationshipCount(a, b));
    }

    @Test
    void shouldRejectIndirectCycle() {

        add(b, a);

        add(c, b);

        assertThrows(
                IllegalArgumentException.class,

                () -> add(a, c)
        );

        assertEquals(0, relationshipCount(a, c));
    }

    @Test
    void shouldRejectReenableWhenCycleWouldResult() {

        add(b, a);

        add(c, b);

        var disabled = service.create(
                a,
                c,
                DependencyType.ON_COMPLETION,
                false
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> service.update(
                        disabled.id(),
                        disabled.version(),
                        disabled.dependencyType(),
                        true
                )
        );

        assertEquals(
                Boolean.FALSE,

                jdbc.queryForObject(
                        """
                        SELECT enabled

                        FROM job_dependencies

                        WHERE id = ?
                        """,

                        Boolean.class,

                        disabled.id()
                )
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT version

                        FROM job_dependencies

                        WHERE id = ?
                        """,

                        Long.class,

                        disabled.id()
                )
        );
    }

    @Test
    void shouldUpdateDependencyAndRejectStaleVersion() {

        var original = add(b, a);

        var updated = service.update(
                original.id(),
                original.version(),
                DependencyType.ON_COMPLETION,
                false
        );

        assertFalse(updated.enabled());

        assertEquals(
                DependencyType.ON_COMPLETION,

                updated.dependencyType()
        );

        assertEquals(1, updated.version());

        assertEquals(
                original.createdBy(),

                updated.createdBy()
        );

        assertEquals(
                original.jobId(),

                updated.jobId()
        );

        assertEquals(
                original.dependsOnJobId(),

                updated.dependsOnJobId()
        );

        assertThrows(
                IllegalStateException.class,

                () -> service.update(
                        original.id(),
                        original.version(),
                        DependencyType.ON_SUCCESS,
                        true
                )
        );
    }

    @Test
    void shouldRequireOwnershipOfBothEndpoints() {

        assertThrows(
                AccessDeniedException.class,

                () -> add(a, foreignJob)
        );

        assertThrows(
                AccessDeniedException.class,

                () -> add(foreignJob, a)
        );

        var dependency = add(b, a);

        authenticate(
                otherOperator,
                "OPERATOR"
        );

        assertThrows(
                AccessDeniedException.class,

                () -> service.update(
                        dependency.id(),
                        dependency.version(),
                        DependencyType.ON_COMPLETION,
                        false
                )
        );
    }

    @Test
    void shouldPermitAdministratorCrossOwnerDependency() {

        authenticate(admin, "ADMIN");

        var dependency = add(a, foreignJob);

        assertEquals(
                admin,

                dependency.createdBy()
        );

        assertEquals(
                1,

                relationshipCount(a, foreignJob)
        );
    }

    @Test
    void shouldRejectUnauthorizedOrDisabledActor() {

        authenticate(viewer, "VIEWER");

        assertThrows(
                AccessDeniedException.class,

                () -> add(b, a)
        );

        // Stale or incorrectly elevated JWT role
        // must not override current database role.

        authenticate(viewer, "OPERATOR");

        assertThrows(
                AccessDeniedException.class,

                () -> add(b, a)
        );

        authenticate(
                disabledOperator,
                "OPERATOR"
        );

        assertThrows(
                AccessDeniedException.class,

                () -> add(b, a)
        );

        assertEquals(0, relationshipCount(b, a));
    }

    @Test
    void shouldPreventEnablingArchivedJobDependency() {

        var dependency = add(b, a);

        jdbc.update(
                """
                UPDATE jobs

                SET status = 'ARCHIVED',

                    version = version + 1,

                    updated_at = clock_timestamp()

                WHERE id = ?
                """,

                a
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> add(c, a)
        );

        var disabled = service.update(
                dependency.id(),
                dependency.version(),
                DependencyType.ON_SUCCESS,
                false
        );

        assertFalse(disabled.enabled());

        assertThrows(
                IllegalArgumentException.class,

                () -> service.update(
                        disabled.id(),
                        disabled.version(),
                        DependencyType.ON_SUCCESS,
                        true
                )
        );
    }

    @Test
    void shouldPreserveVersionForUnchangedDependency() {

        var original = add(b, a);

        var unchanged = service.update(
                original.id(),
                original.version(),
                original.dependencyType(),
                original.enabled()
        );

        assertEquals(original, unchanged);
    }

    @Test
    void shouldSerializeConcurrentReciprocalDependencies()
            throws Exception {

        var executor =
                Executors.newFixedThreadPool(2);

        CountDownLatch firstInserted =
                new CountDownLatch(1);

        CountDownLatch allowCommit =
                new CountDownLatch(1);

        TransactionTemplate transaction =
                new TransactionTemplate(
                        transactionManager
                );

        transaction.setIsolationLevel(
                TransactionDefinition
                        .ISOLATION_READ_COMMITTED
        );

        transaction.setTimeout(30);

        try {

            var first = executor.submit(() -> {

                authenticate(operator, "OPERATOR");

                try {

                    return transaction.execute(status -> {

                        var result = add(b, a);

                        firstInserted.countDown();

                        try {

                            if (!allowCommit.await(
                                    15,
                                    TimeUnit.SECONDS
                            )) {

                                throw new IllegalStateException(
                                        "Commit signal timeout"
                                );
                            }

                        } catch (
                                InterruptedException exception
                        ) {

                            Thread.currentThread().interrupt();

                            throw new IllegalStateException(
                                    exception
                            );
                        }

                        return result;
                    });

                } finally {

                    SecurityContextHolder.clearContext();
                }
            });

            assertTrue(
                    firstInserted.await(
                            10,
                            TimeUnit.SECONDS
                    )
            );

            var second = executor.submit(() -> {

                authenticate(operator, "OPERATOR");

                try {

                    return add(a, b);

                } finally {

                    SecurityContextHolder.clearContext();
                }
            });

            boolean waitingForGraphLock = false;

            long deadline = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(8);

            while (System.nanoTime() < deadline) {

                Boolean waiting = jdbc.queryForObject(
                        """
                        SELECT EXISTS (

                            SELECT 1

                            FROM pg_locks

                            WHERE relation =
                                'job_dependencies'::regclass

                              AND mode =
                                'ShareRowExclusiveLock'

                              AND NOT granted
                        )
                        """,

                        Boolean.class
                );

                if (Boolean.TRUE.equals(waiting)) {

                    waitingForGraphLock = true;

                    break;
                }

                Thread.sleep(50);
            }

            assertTrue(
                    waitingForGraphLock,

                    "Second transaction must wait "
                            + "for the graph lock"
            );

            assertFalse(second.isDone());

            allowCommit.countDown();

            assertNotNull(
                    first.get(
                            10,
                            TimeUnit.SECONDS
                    )
            );

            var rejected = assertThrows(
                    ExecutionException.class,

                    () -> second.get(
                            10,
                            TimeUnit.SECONDS
                    )
            );

            assertInstanceOf(
                    IllegalArgumentException.class,

                    rejected.getCause()
            );

            assertTrue(
                    rejected.getCause()
                            .getMessage()
                            .contains("cycle")
            );

            assertEquals(
                    1,

                    relationshipCount(b, a)
            );

            assertEquals(
                    0,

                    relationshipCount(a, b)
            );

        } finally {

            allowCommit.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            30,
                            TimeUnit.SECONDS
                    )
            );
        }
    }

    private long dependencyAuditCount() {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)

                FROM audit_logs

                WHERE resource_type = 'DEPENDENCY'

                  AND actor_user_id = ?
                """,

                Long.class,

                operator
        );
    }

    private TransactionTemplate graphTransaction() {

        TransactionTemplate transaction =
                new TransactionTemplate(
                        transactionManager
                );

        transaction.setIsolationLevel(
                TransactionDefinition
                        .ISOLATION_READ_COMMITTED
        );

        transaction.setTimeout(30);

        return transaction;
    }

    @Test
    void shouldRollbackDependencyCreationAndAudit() {

        assertEquals(0, dependencyAuditCount());

        graphTransaction().executeWithoutResult(status -> {

            var created = add(b, a);

            assertTrue(created.id() > 0);

            assertEquals(1, relationshipCount(b, a));

            assertEquals(1, dependencyAuditCount());

            status.setRollbackOnly();
        });

        assertEquals(0, relationshipCount(b, a));

        assertEquals(0, dependencyAuditCount());
    }

    @Test
    void shouldRollbackDependencyUpdateAndAudit() {

        var original = add(b, a);

        assertEquals(1, dependencyAuditCount());

        graphTransaction().executeWithoutResult(status -> {

            var updated = service.update(

                    original.id(),

                    original.version(),

                    DependencyType.ON_COMPLETION,

                    false
            );

            assertEquals(1, updated.version());

            assertFalse(updated.enabled());

            assertEquals(2, dependencyAuditCount());

            status.setRollbackOnly();
        });

        var persisted = service.get(original.id());

        assertEquals(original, persisted);

        assertEquals(1, dependencyAuditCount());
    }

    @Test
    void shouldNotRecordSuccessAuditForRejectedMutations() {

        var original = add(b, a);

        assertEquals(1, dependencyAuditCount());

        assertThrows(
                IllegalArgumentException.class,

                () -> add(a, b)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> add(b, a)
        );

        assertThrows(
                IllegalStateException.class,

                () -> service.update(
                        original.id(),
                        original.version() + 1,
                        DependencyType.ON_COMPLETION,
                        false
                )
        );

        assertThrows(
                AccessDeniedException.class,

                () -> add(a, foreignJob)
        );

        assertEquals(1, dependencyAuditCount());

        assertEquals(
                original,
                service.get(original.id())
        );

        assertEquals(0, relationshipCount(a, b));

        assertEquals(0, relationshipCount(a, foreignJob));
    }

    @Test
    void shouldRejectIncompatibleTransactionIsolation() {

        TransactionTemplate transaction =
                new TransactionTemplate(
                        transactionManager
                );

        transaction.setIsolationLevel(
                TransactionDefinition
                        .ISOLATION_REPEATABLE_READ
        );

        assertThrows(
                IllegalStateException.class,

                () -> transaction.executeWithoutResult(
                        status -> add(b, a)
                )
        );

        assertEquals(0, relationshipCount(b, a));

        assertEquals(0, dependencyAuditCount());
    }

    @Test
    void shouldSerializeConcurrentDependencyReactivation()
            throws Exception {

        var forward = service.create(

                b,

                a,

                DependencyType.ON_SUCCESS,

                false
        );

        var reverse = service.create(

                a,

                b,

                DependencyType.ON_COMPLETION,

                false
        );

        assertEquals(2, dependencyAuditCount());

        var executor =
                Executors.newFixedThreadPool(2);

        CountDownLatch firstUpdated =
                new CountDownLatch(1);

        CountDownLatch allowCommit =
                new CountDownLatch(1);

        try {

            var first = executor.submit(() -> {

                authenticate(operator, "OPERATOR");

                try {

                    return graphTransaction().execute(status -> {

                        var updated = service.update(

                                forward.id(),

                                forward.version(),

                                forward.dependencyType(),

                                true
                        );

                        firstUpdated.countDown();

                        try {

                            if (!allowCommit.await(
                                    15,
                                    TimeUnit.SECONDS
                            )) {

                                throw new IllegalStateException(
                                        "Commit signal timeout"
                                );
                            }

                        } catch (
                                InterruptedException exception
                        ) {

                            Thread.currentThread().interrupt();

                            throw new IllegalStateException(
                                    exception
                            );
                        }

                        return updated;
                    });

                } finally {

                    SecurityContextHolder.clearContext();
                }
            });

            assertTrue(
                    firstUpdated.await(
                            10,
                            TimeUnit.SECONDS
                    )
            );

            var second = executor.submit(() -> {

                authenticate(operator, "OPERATOR");

                try {

                    return service.update(

                            reverse.id(),

                            reverse.version(),

                            reverse.dependencyType(),

                            true
                    );

                } finally {

                    SecurityContextHolder.clearContext();
                }
            });

            boolean blocked = false;

            long deadline = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(8);

            while (System.nanoTime() < deadline) {

                Boolean waiting = jdbc.queryForObject(
                        """
                        SELECT EXISTS (

                            SELECT 1

                            FROM pg_locks

                            WHERE relation =
                                'job_dependencies'::regclass

                              AND mode =
                                'ShareRowExclusiveLock'

                              AND NOT granted
                        )
                        """,

                        Boolean.class
                );

                if (Boolean.TRUE.equals(waiting)) {

                    blocked = true;

                    break;
                }

                Thread.sleep(50);
            }

            assertTrue(
                    blocked,

                    "Concurrent reactivation must wait"
            );

            assertFalse(second.isDone());

            allowCommit.countDown();

            var accepted = first.get(
                    10,
                    TimeUnit.SECONDS
            );

            assertNotNull(accepted);

            assertTrue(accepted.enabled());

            assertEquals(1, accepted.version());

            var rejected = assertThrows(

                    ExecutionException.class,

                    () -> second.get(
                            10,
                            TimeUnit.SECONDS
                    )
            );

            assertInstanceOf(

                    IllegalArgumentException.class,

                    rejected.getCause()
            );

            assertTrue(

                    rejected.getCause()
                            .getMessage()
                            .contains("cycle")
            );

            assertTrue(
                    service.get(forward.id()).enabled()
            );

            var unchanged = service.get(reverse.id());

            assertFalse(unchanged.enabled());

            assertEquals(0, unchanged.version());

            // Two creation audits and exactly
            // one successful activation audit.

            assertEquals(3, dependencyAuditCount());

        } finally {

            allowCommit.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            30,
                            TimeUnit.SECONDS
                    )
            );
        }
    }


    private record GraphRace<A, B>(
            A first,
            B second,
            Throwable secondFailure
    ) {}

    private long workflowCount() {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM workflow_runs
                WHERE requested_by = ?
                """,
                Long.class,
                operator
        );
    }

    private long workflowCreationAuditCount() {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = 'WORKFLOW'
                  AND action = 'WORKFLOW_CREATED'
                  AND actor_user_id = ?
                """,
                Long.class,
                operator
        );
    }

    private <A, B> GraphRace<A, B> raceGraphOperations(

            java.util.function.Supplier<A> firstOperation,

            java.util.function.Supplier<B> secondOperation

    ) throws Exception {

        var executor =
                Executors.newFixedThreadPool(2);

        CountDownLatch firstCompleted =
                new CountDownLatch(1);

        CountDownLatch allowCommit =
                new CountDownLatch(1);

        var firstPid =
                new java.util.concurrent.CompletableFuture<Integer>();

        var secondPid =
                new java.util.concurrent.CompletableFuture<Integer>();

        try {

            var first = executor.submit(() -> {

                authenticate(operator, "OPERATOR");

                try {

                    return graphTransaction().execute(status -> {

                        firstPid.complete(

                                jdbc.queryForObject(
                                        "SELECT pg_backend_pid()",
                                        Integer.class
                                )
                        );

                        A result = firstOperation.get();

                        firstCompleted.countDown();

                        try {

                            if (!allowCommit.await(
                                    15,
                                    TimeUnit.SECONDS
                            )) {

                                throw new IllegalStateException(
                                        "Graph commit signal timeout"
                                );
                            }

                        } catch (InterruptedException exception) {

                            Thread.currentThread().interrupt();

                            throw new IllegalStateException(
                                    exception
                            );
                        }

                        return result;
                    });

                } finally {

                    SecurityContextHolder.clearContext();
                }
            });

            assertTrue(

                    firstCompleted.await(
                            10,
                            TimeUnit.SECONDS
                    ),

                    "First graph operation did not complete"
            );

            var second = executor.submit(() -> {

                authenticate(operator, "OPERATOR");

                try {

                    return graphTransaction().execute(status -> {

                        secondPid.complete(

                                jdbc.queryForObject(
                                        "SELECT pg_backend_pid()",
                                        Integer.class
                                )
                        );

                        return secondOperation.get();
                    });

                } finally {

                    SecurityContextHolder.clearContext();
                }
            });

            int blocker = firstPid.get(
                    5,
                    TimeUnit.SECONDS
            );

            int blocked = secondPid.get(
                    5,
                    TimeUnit.SECONDS
            );

            assertNotEquals(blocker, blocked);

            boolean observedLockWait = false;

            long deadline = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(8);

            while (System.nanoTime() < deadline) {

                Boolean waiting = jdbc.queryForObject(
                        """
                        SELECT

                            ? = ANY(pg_blocking_pids(?))

                            AND EXISTS (

                                SELECT 1

                                FROM pg_locks

                                WHERE pid = ?

                                  AND relation =
                                      'job_dependencies'::regclass

                                  AND mode =
                                      'ShareRowExclusiveLock'

                                  AND NOT granted
                            )
                        """,

                        Boolean.class,

                        blocker,

                        blocked,

                        blocked
                );

                if (Boolean.TRUE.equals(waiting)) {

                    observedLockWait = true;

                    break;
                }

                Thread.sleep(50);
            }

            assertTrue(

                    observedLockWait,

                    "Expected second transaction to wait "
                            + "for first transaction's graph lock"
            );

            assertFalse(second.isDone());

            allowCommit.countDown();

            A firstResult = first.get(
                    10,
                    TimeUnit.SECONDS
            );

            try {

                B secondResult = second.get(
                        10,
                        TimeUnit.SECONDS
                );

                return new GraphRace<>(
                        firstResult,
                        secondResult,
                        null
                );

            } catch (ExecutionException exception) {

                return new GraphRace<>(
                        firstResult,
                        null,
                        exception.getCause()
                );
            }

        } finally {

            allowCommit.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            30,
                            TimeUnit.SECONDS
                    )
            );
        }
    }

    @Test
    void shouldSerializeConcurrentWorkflowCreation()
            throws Exception {

        add(b, a);

        add(c, b);

        UUID requestId = UUID.randomUUID();

        var race = raceGraphOperations(

                () -> creation.create(c, requestId),

                () -> creation.create(c, requestId)
        );

        assertNull(race.secondFailure());

        assertTrue(race.first().created());

        assertFalse(race.second().created());

        assertEquals(
                race.first().run(),
                race.second().run()
        );

        var run = race.first().run();

        assertEquals(1, workflowCount());

        assertEquals(1, workflowCreationAuditCount());

        assertEquals(
                3,
                workflows.findNodes(run.id()).size()
        );

        assertEquals(
                2,
                workflows.findEdges(run.id()).size()
        );
    }

    @Test
    void shouldRejectConcurrentRequestIdentityConflict()
            throws Exception {

        UUID requestId = UUID.randomUUID();

        var race = raceGraphOperations(

                () -> creation.create(c, requestId),

                () -> creation.create(a, requestId)
        );

        assertTrue(race.first().created());

        assertNull(race.second());

        assertInstanceOf(

                WorkflowCreationService
                        .RequestConflictException.class,

                race.secondFailure()
        );

        assertEquals(1, workflowCount());

        assertEquals(1, workflowCreationAuditCount());

        assertEquals(
                c,
                race.first().run().targetJobId()
        );
    }

    @Test
    void shouldSerializeWorkflowSnapshotAndGraphMutation()
            throws Exception {

        add(c, b);

        var race = raceGraphOperations(

                () -> creation.create(
                        c,
                        UUID.randomUUID()
                ),

                () -> add(b, a)
        );

        assertNull(race.secondFailure());

        assertNotNull(race.second());

        var original = race.first().run();

        assertEquals(

                List.of(b, c),

                workflows.findNodes(original.id())
                        .stream()
                        .map(WorkflowModels.Node::jobId)
                        .toList()
        );

        assertEquals(
                1,
                workflows.findEdges(original.id()).size()
        );

        var next = creation.create(
                c,
                UUID.randomUUID()
        ).run();

        assertEquals(

                List.of(a, b, c),

                workflows.findNodes(next.id())
                        .stream()
                        .map(WorkflowModels.Node::jobId)
                        .toList()
        );

        assertEquals(
                2,
                workflows.findEdges(next.id()).size()
        );

        assertEquals(
                2,
                workflows.findNodes(original.id()).size()
        );

        assertEquals(2, workflowCount());

        assertEquals(2, workflowCreationAuditCount());
    }

    @Test
    void shouldRollbackCompleteWorkflowSnapshotAndAudit() {

        add(b, a);

        add(c, b);

        UUID requestId = UUID.randomUUID();

        graphTransaction().executeWithoutResult(status -> {

            var run = creation.create(
                    c,
                    requestId
            ).run();

            assertEquals(
                    3,
                    workflows.findNodes(run.id()).size()
            );

            assertEquals(
                    2,
                    workflows.findEdges(run.id()).size()
            );

            assertEquals(1, workflowCount());

            assertEquals(1, workflowCreationAuditCount());

            status.setRollbackOnly();
        });

        assertEquals(0, workflowCount());

        assertEquals(0, workflowCreationAuditCount());

        assertTrue(
                workflows.findByRequest(
                        operator,
                        requestId
                ).isEmpty()
        );

        var retry = creation.create(
                c,
                requestId
        );

        assertTrue(retry.created());

        assertEquals(1, workflowCount());

        assertEquals(1, workflowCreationAuditCount());
    }

    @Test
    void shouldPreserveConsistentWorkflowReadSnapshot() {

        var run = creation.create(
                c,
                UUID.randomUUID()
        ).run();

        TransactionTemplate reader =
                new TransactionTemplate(
                        transactionManager
                );

        reader.setReadOnly(true);

        reader.setIsolationLevel(
                TransactionDefinition
                        .ISOLATION_REPEATABLE_READ
        );

        reader.executeWithoutResult(status -> {

            var before = queries.graph(
                    run.workflowId()
            );

            assertEquals(

                    WorkflowRunStatus.RUNNING,

                    before.workflow().status()
            );

            TransactionTemplate writer =
                    graphTransaction();

            writer.setPropagationBehavior(
                    TransactionDefinition
                            .PROPAGATION_REQUIRES_NEW
            );

            writer.executeWithoutResult(writeStatus -> {

                assertEquals(

                        1,

                        jdbc.update(
                                """
                                UPDATE workflow_runs

                                SET status = 'CANCEL_REQUESTED',

                                    cancellation_requested_at =
                                        clock_timestamp(),

                                    updated_at = clock_timestamp(),

                                    version = version + 1

                                WHERE id = ?
                                """,

                                run.id()
                        )
                );
            });

            var during = queries.graph(
                    run.workflowId()
            );

            assertEquals(before, during);
        });

        var fresh = queries.get(
                run.workflowId()
        );

        assertEquals(

                WorkflowRunStatus.CANCEL_REQUESTED,

                fresh.status()
        );

        assertEquals(1, fresh.version());

        assertNotNull(
                fresh.cancellationRequestedAt()
        );
    }

}
