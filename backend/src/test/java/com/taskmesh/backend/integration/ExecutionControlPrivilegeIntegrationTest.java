package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;

import com.taskmesh.backend.user.UserAdminService;
import com.taskmesh.backend.user.UserAdminDtos.UpdateAccessRequest;

import com.taskmesh.common.domain.*;

import jakarta.persistence.EntityManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.transaction.annotation.Transactional;

import org.springframework.web.context.WebApplicationContext;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class ExecutionControlPrivilegeIntegrationTest {

    @Autowired
    private WebApplicationContext context;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JobRepository jobs;

    @Autowired
    private UserAdminService administration;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private EntityManager entityManager;

    private MockMvc mvc;

    @BeforeEach
    void prepare() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        mvc = MockMvcBuilders
                .webAppContextSetup(context)
                .apply(springSecurity())
                .build();
    }

    private AppUser user(UserRole role) {

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID()
                        + "@taskmesh.test"
        );

        user.setFullName(
                "Execution Control Privilege Test"
        );

        user.setPasswordHash(
                "test-only-password-hash"
        );

        user.setRole(role);

        user.setEnabled(true);

        return users.saveAndFlush(user);
    }

    private Job job(AppUser owner) {

        Job job = new Job();

        job.setCreatedBy(owner.getId());

        job.setName(
                "Execution Control Privilege Job"
        );

        job.setJobType(JobType.SIMULATION);

        job.setPriority(JobPriority.NORMAL);

        job.setStatus(JobStatus.ACTIVE);

        job.setPayload(
                Map.of("durationMs", 500)
        );

        job.setTimeoutSeconds(120);
        job.setMaxRetries(2);
        job.setRetryDelaySeconds(15);

        return jobs.saveAndFlush(job);
    }

    private void changeRole(
            AppUser actor,
            UserRole role
    ) {

        entityManager.flush();

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE app_users
                        SET role = ?,
                            version = version + 1
                        WHERE id = ?
                        """,
                        role.name(),
                        actor.getId()
                )
        );

        /*
         * Deliberately retain the managed actor's
         * previous state in the persistence context.
         */
    }

    private void disable(AppUser actor) {

        entityManager.flush();

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE app_users
                        SET enabled = false,
                            version = version + 1
                        WHERE id = ?
                        """,
                        actor.getId()
                )
        );
    }

    private ResultActions pause(
            AppUser actor,
            UserRole authority,
            Job job
    ) throws Exception {

        return mvc.perform(
                post(
                        "/api/jobs/{id}/pause",
                        job.getId()
                )

                .with(
                        jwt()
                                .jwt(token -> token.subject(
                                        actor.getId().toString()
                                ))
                                .authorities(
                                        new SimpleGrantedAuthority(
                                                "ROLE_" + authority.name()
                                        )
                                )
                )

                .contentType(
                        MediaType.APPLICATION_JSON
                )

                .content(
                        """
                        {"expectedVersion": %d}
                        """.formatted(
                                job.getVersion()
                        )
                )
        );
    }

    private Map<String, Object> jobState(Job job) {

        return jdbc.queryForMap(
                """
                SELECT status, version
                FROM jobs
                WHERE id = ?
                """,
                job.getId()
        );
    }

    private long auditCount(
            String resourceType,
            Long resourceId
    ) {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE resource_type = ?
                  AND resource_id = ?
                """,
                Long.class,
                resourceType,
                resourceId.toString()
        );
    }

    private Map<String, Object> accountState(
            AppUser user
    ) {

        return jdbc.queryForMap(
                """
                SELECT role, enabled, version
                FROM app_users
                WHERE id = ?
                """,
                user.getId()
        );
    }

    private <T> T asAdministrator(
            AppUser authenticated,
            Supplier<T> operation
    ) {

        var previous =
                SecurityContextHolder.getContext();

        Jwt token = Jwt.withTokenValue(
                        "privilege-integration-test"
                )
                .header("alg", "none")
                .subject(
                        authenticated.getId().toString()
                )
                .build();

        var authentication =
                new JwtAuthenticationToken(
                        token,
                        List.of(
                                new SimpleGrantedAuthority(
                                        "ROLE_ADMIN"
                                )
                        )
                );

        var securityContext =
                SecurityContextHolder.createEmptyContext();

        securityContext.setAuthentication(
                authentication
        );

        SecurityContextHolder.setContext(
                securityContext
        );

        try {

            return operation.get();

        } finally {

            SecurityContextHolder.setContext(
                    previous
            );
        }
    }

    private void assertAccessUpdateRejected(
            AppUser authenticated,
            AppUser suppliedActor,
            AppUser target,
            long expectedVersion,
            HttpStatus expectedStatus
    ) {

        var before = accountState(target);

        long audits = auditCount(
                "USER",
                target.getId()
        );

        var exception = assertThrows(
                ResponseStatusException.class,

                () -> asAdministrator(
                        authenticated,

                        () -> administration.updateAccess(
                                suppliedActor.getId(),
                                target.getId(),

                                new UpdateAccessRequest(
                                        UserRole.VIEWER,
                                        true,
                                        expectedVersion
                                )
                        )
                )
        );

        assertEquals(
                expectedStatus,
                exception.getStatusCode()
        );

        assertEquals(
                before,
                accountState(target)
        );

        assertEquals(
                audits,
                auditCount("USER", target.getId())
        );
    }

    @Test
    void shouldRejectJobMutationForStaleEnabledAccount()
            throws Exception {

        var actor = user(UserRole.OPERATOR);

        var job = job(actor);

        var before = jobState(job);

        long audits = auditCount(
                "JOB",
                job.getId()
        );

        disable(actor);

        assertTrue(actor.isEnabled());

        pause(actor, UserRole.OPERATOR, job)
                .andExpect(status().isForbidden());

        assertEquals(before, jobState(job));

        assertEquals(
                audits,
                auditCount("JOB", job.getId())
        );
    }

    @Test
    void shouldRejectJobMutationForStaleOperatorRole()
            throws Exception {

        var actor = user(UserRole.OPERATOR);

        var job = job(actor);

        var before = jobState(job);

        long audits = auditCount(
                "JOB",
                job.getId()
        );

        changeRole(actor, UserRole.VIEWER);

        assertEquals(
                UserRole.OPERATOR,
                actor.getRole()
        );

        pause(actor, UserRole.OPERATOR, job)
                .andExpect(status().isForbidden());

        assertEquals(before, jobState(job));

        assertEquals(
                audits,
                auditCount("JOB", job.getId())
        );
    }

    @Test
    void shouldRejectForeignJobMutationAfterAdministratorDemotion()
            throws Exception {

        var administrator = user(UserRole.ADMIN);

        var owner = user(UserRole.OPERATOR);

        var job = job(owner);

        var before = jobState(job);

        changeRole(
                administrator,
                UserRole.OPERATOR
        );

        pause(administrator, UserRole.ADMIN, job)
                .andExpect(status().isNotFound());

        assertEquals(before, jobState(job));

        assertEquals(
                0L,
                auditCount("JOB", job.getId())
        );
    }

    @Test
    void shouldAllowAuthorizedJobMutationAfterLockedRefresh()
            throws Exception {

        var actor = user(UserRole.OPERATOR);

        var job = job(actor);

        long version = job.getVersion();

        pause(actor, UserRole.OPERATOR, job)
                .andExpect(status().isOk());

        assertEquals(
                "PAUSED",
                jobState(job).get("status")
        );

        assertEquals(
                version + 1,
                ((Number) jobState(job)
                        .get("version")).longValue()
        );

        assertEquals(
                1L,
                auditCount("JOB", job.getId())
        );
    }

    @Test
    void shouldRejectMismatchedAdministrativeActorIdentity() {

        var authenticated = user(UserRole.ADMIN);

        var supplied = user(UserRole.ADMIN);

        var target = user(UserRole.OPERATOR);

        assertAccessUpdateRejected(
                authenticated,
                supplied,
                target,
                target.getVersion(),
                HttpStatus.FORBIDDEN
        );
    }

    @Test
    void shouldRejectAccessUpdateForStaleAdministratorRole() {

        var actor = user(UserRole.ADMIN);

        var target = user(UserRole.OPERATOR);

        changeRole(actor, UserRole.OPERATOR);

        assertEquals(
                UserRole.ADMIN,
                actor.getRole()
        );

        assertAccessUpdateRejected(
                actor,
                actor,
                target,
                target.getVersion(),
                HttpStatus.FORBIDDEN
        );
    }

    @Test
    void shouldRejectAccessUpdateForStaleTargetVersion() {

        var actor = user(UserRole.ADMIN);

        var target = user(UserRole.OPERATOR);

        long staleVersion = target.getVersion();

        disable(target);

        assertAccessUpdateRejected(
                actor,
                actor,
                target,
                staleVersion,
                HttpStatus.CONFLICT
        );
    }

    @Test
    void shouldAllowCurrentAdministratorAccessUpdate() {

        var actor = user(UserRole.ADMIN);

        var target = user(UserRole.OPERATOR);

        long version = target.getVersion();

        var result = asAdministrator(
                actor,

                () -> administration.updateAccess(
                        actor.getId(),
                        target.getId(),

                        new UpdateAccessRequest(
                                UserRole.VIEWER,
                                true,
                                version
                        )
                )
        );

        assertEquals(
                UserRole.VIEWER,
                result.role()
        );

        assertEquals(
                version + 1,
                result.version()
        );

        assertEquals(
                "VIEWER",
                accountState(target).get("role")
        );

        assertEquals(
                1L,
                auditCount("USER", target.getId())
        );

        assertEquals(
                1L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE resource_type = 'USER'
                          AND resource_id = ?
                          AND actor_user_id = ?
                          AND action = 'USER_ACCESS_UPDATED'
                        """,
                        Long.class,
                        target.getId().toString(),
                        actor.getId()
                )
        );
    }

    @Test
    void shouldRejectAccountListingAfterAdministratorDemotion() {

        var administrator = user(UserRole.ADMIN);

        changeRole(
                administrator,
                UserRole.OPERATOR
        );

        assertEquals(
                UserRole.ADMIN,
                administrator.getRole()
        );

        var failure = assertThrows(
                ResponseStatusException.class,

                () -> asAdministrator(
                        administrator,

                        () -> administration.listUsers(
                                null,
                                null,
                                0,
                                20
                        )
                )
        );

        assertEquals(
                HttpStatus.FORBIDDEN,
                failure.getStatusCode()
        );

        assertEquals(
                0L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE actor_user_id = ?
                          AND action = 'USER_LIST_ACCESSED'
                          AND outcome = 'SUCCESS'
                        """,
                        Long.class,
                        administrator.getId()
                )
        );
    }

    @Test
    void shouldRejectAccountDetailAccessAfterAdministratorDisabled() {

        var administrator = user(UserRole.ADMIN);

        var target = user(UserRole.OPERATOR);

        disable(administrator);

        assertTrue(administrator.isEnabled());

        var failure = assertThrows(
                ResponseStatusException.class,

                () -> asAdministrator(
                        administrator,

                        () -> administration.getUser(
                                target.getId()
                        )
                )
        );

        assertEquals(
                HttpStatus.FORBIDDEN,
                failure.getStatusCode()
        );

        assertEquals(
                0L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE actor_user_id = ?
                          AND action = 'USER_DETAILS_ACCESSED'
                          AND outcome = 'SUCCESS'
                        """,
                        Long.class,
                        administrator.getId()
                )
        );
    }
}
