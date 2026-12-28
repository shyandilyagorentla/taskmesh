package com.taskmesh.backend.integration;

import com.taskmesh.backend.audit.AuditLogQueryService;
import com.taskmesh.backend.audit.AuditLogQueryService.Filter;
import com.taskmesh.backend.audit.AuditLogQueryService.AuditSlice;
import com.taskmesh.backend.audit.AuditLogQueryService.AuditSummary;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.repository.AppUserRepository;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;
import com.taskmesh.common.domain.UserRole;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.time.ZoneOffset;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;


import com.taskmesh.backend.security.JwtService;

import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class AuditLogQueryIntegrationTest {

    private static final Instant TIME =
            Instant.parse("2026-12-28T08:00:00Z");

    private static final String RESOURCE =
            "AUDIT_QUERY_TEST";

    @Autowired
    private AuditLogQueryService queries;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JdbcTemplate jdbc;

    private final List<Long> fixtureUsers =
            new ArrayList<>();

    private final List<UUID> fixtureAudits =
            new ArrayList<>();

    private AppUser administrator;
    private AppUser operator;

    private UUID first;
    private UUID second;
    private UUID third;
    private UUID fourth;

    private UUID correlation;

    @BeforeEach
    void setup() {

        requireTestDatabase();

        assertFalse(
                TransactionSynchronizationManager
                        .isActualTransactionActive()
        );

        administrator = user(UserRole.ADMIN);
        operator = user(UserRole.OPERATOR);

        correlation = UUID.randomUUID();

        first = insert(
                AuditActorType.USER,
                administrator.getId(),
                "TEST_ACTION_A",
                "resource-a",
                AuditOutcome.SUCCESS,
                null,
                TIME
        );

        second = insert(
                AuditActorType.USER,
                operator.getId(),
                "TEST_ACTION_B",
                "resource-b",
                AuditOutcome.DENIED,
                correlation,
                TIME.plusSeconds(1)
        );

        third = insert(
                AuditActorType.SYSTEM,
                null,
                "TEST_ACTION_B",
                "resource-c",
                AuditOutcome.SUCCESS,
                correlation,
                TIME.plusSeconds(1)
        );

        fourth = insert(
                AuditActorType.ANONYMOUS,
                null,
                "TEST_ACTION_C",
                "resource-d",
                AuditOutcome.FAILURE,
                null,
                TIME.plusSeconds(2)
        );
    }

    private void requireTestDatabase() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );
    }

    @AfterEach
    void cleanup() {

        requireTestDatabase();

        for (UUID id : fixtureAudits) {

            jdbc.update(
                    """
                    DELETE FROM audit_logs
                    WHERE audit_id = ?
                      AND resource_type = ?
                    """,
                    id,
                    RESOURCE
            );
        }

        for (Long id : fixtureUsers) {

            jdbc.update(
                    """
                    DELETE FROM audit_logs
                    WHERE actor_user_id = ?
                      AND (
                          action IN (
                              'AUDIT_LIST_ACCESSED',
                              'AUDIT_DETAILS_ACCESSED'
                          )
                          OR (
                              action = 'PRIVILEGED_ACCESS_DENIED'
                              AND metadata ->> 'operation' IN (
                                  'AUDIT_LIST', 'AUDIT_DETAILS'
                              )
                          )
                      )
                    """,
                    id
            );

            jdbc.update(
                    """
                    DELETE FROM app_users
                    WHERE id = ?
                      AND full_name =
                          'Audit Retrieval Test'
                    """,
                    id
            );
        }
    }

    private AppUser user(UserRole role) {

        AppUser user = new AppUser();

        user.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        user.setFullName("Audit Retrieval Test");
        user.setPasswordHash("test-only-password-hash");
        user.setRole(role);
        user.setEnabled(true);

        user = users.saveAndFlush(user);

        fixtureUsers.add(user.getId());

        return user;
    }

    private UUID insert(
            AuditActorType type,
            Long actorId,
            String action,
            String resourceId,
            AuditOutcome outcome,
            UUID correlationId,
            Instant occurred
    ) {

        UUID id = UUID.randomUUID();

        String identifier = actorId == null
                ? type.name().toLowerCase(
                        java.util.Locale.ROOT
                )
                : "user:" + actorId;

        /*
         * Deliberately bypass the writer for historical
         * test fixtures. These records must be protected
         * at the read boundary without modifying them.
         */
        assertEquals(
                1,
                jdbc.update(
                        """
                        INSERT INTO audit_logs (
                            audit_id,
                            actor_type,
                            actor_user_id,
                            actor_identifier,
                            action,
                            resource_type,
                            resource_id,
                            outcome,
                            description,
                            previous_state,
                            new_state,
                            metadata,
                            correlation_id,
                            occurred_at
                        )
                        VALUES (
                            ?, ?, ?, ?, ?, ?, ?, ?, ?,
                            CAST(? AS jsonb),
                            CAST(? AS jsonb),
                            CAST(? AS jsonb),
                            ?, ?
                        )
                        """,
                        id,
                        type.name(),
                        actorId,
                        identifier,
                        action,
                        RESOURCE,
                        resourceId,
                        outcome.name(),
                        "password=synthetic-hidden",
                        """
                        {"password":"synthetic-hidden",
                         "enabled":true}
                        """,
                        """
                        {"status":"RUNNING",
                         "errorMessage":"synthetic-hidden"}
                        """,
                        """
                        {"fencingToken":7,
                         "nested":{
                             "accessToken":"synthetic-hidden",
                             "status":"RUNNING"
                         }}
                        """,
                        correlationId,
                        occurred.atOffset(ZoneOffset.UTC)
                )
        );

        fixtureAudits.add(id);

        return id;
    }

    private <T> T as(
            AppUser actor,
            UserRole authority,
            Supplier<T> operation
    ) {

        var previous =
                SecurityContextHolder.getContext();

        Jwt jwt = Jwt.withTokenValue(
                        "audit-query-integration-test"
                )
                .header("alg", "none")
                .subject(actor.getId().toString())
                .build();

        var authentication =
                new JwtAuthenticationToken(
                        jwt,
                        List.of(
                                new SimpleGrantedAuthority(
                                        "ROLE_" + authority.name()
                                )
                        )
                );

        var context =
                SecurityContextHolder.createEmptyContext();

        context.setAuthentication(authentication);

        SecurityContextHolder.setContext(context);

        try {

            return operation.get();

        } finally {

            SecurityContextHolder.setContext(previous);
        }
    }

    private <T> T asAdmin(Supplier<T> operation) {

        return as(
                administrator,
                UserRole.ADMIN,
                operation
        );
    }

    private Filter filter(int page, int size) {

        return new Filter(
                page, size,
                null, null, null,
                RESOURCE, null,
                null, null, null, null
        );
    }

    private List<UUID> ids(AuditSlice slice) {

        return slice.content().stream()
                .map(AuditSummary::auditId)
                .toList();
    }

    private String stored(UUID id) {

        return jdbc.queryForObject(
                """
                SELECT to_jsonb(a)::text
                FROM audit_logs a
                WHERE audit_id = ?
                """,
                String.class,
                id
        );
    }

    @Test
    void shouldReturnDeterministicNewestFirstAuditSlices() {

        var page0 = asAdmin(
                () -> queries.query(filter(0, 2))
        );

        var page1 = asAdmin(
                () -> queries.query(filter(1, 2))
        );

        var page2 = asAdmin(
                () -> queries.query(filter(2, 2))
        );

        assertEquals(
                List.of(fourth, third),
                ids(page0)
        );

        assertEquals(
                List.of(second, first),
                ids(page1)
        );

        assertTrue(page0.hasNext());
        assertFalse(page0.hasPrevious());

        assertFalse(page1.hasNext());
        assertTrue(page1.hasPrevious());

        assertTrue(page2.content().isEmpty());
        assertFalse(page2.hasNext());
        assertTrue(page2.hasPrevious());

        assertEquals(0, page0.page());
        assertEquals(2, page0.size());

        assertThrows(
                UnsupportedOperationException.class,
                () -> page0.content().clear()
        );
    }

    @Test
    void shouldCombineAllAuditFiltersUsingExactMatches() {

        Filter filter = new Filter(
                0, 20,
                AuditActorType.USER,
                operator.getId(),
                "TEST_ACTION_B",
                RESOURCE,
                "resource-b",
                AuditOutcome.DENIED,
                correlation,
                TIME.plusSeconds(1),
                TIME.plusSeconds(2)
        );

        assertEquals(
                List.of(second),
                ids(asAdmin(() -> queries.query(filter)))
        );
    }

    @Test
    void shouldSupportIndependentActorActionOutcomeAndCorrelationFilters() {

        var filters = List.of(

                new Filter(
                        0, 20,
                        AuditActorType.USER,
                        null, null,
                        RESOURCE, null,
                        null, null, null, null
                ),

                new Filter(
                        0, 20,
                        null, null,
                        "TEST_ACTION_B",
                        RESOURCE, null,
                        null, null, null, null
                ),

                new Filter(
                        0, 20,
                        null, null, null,
                        RESOURCE, null,
                        AuditOutcome.FAILURE,
                        null, null, null
                ),

                new Filter(
                        0, 20,
                        null, null, null,
                        RESOURCE, null,
                        null, correlation,
                        null, null
                )
        );

        var expected = List.of(
                List.of(second, first),
                List.of(third, second),
                List.of(fourth),
                List.of(third, second)
        );

        for (int i = 0; i < filters.size(); i++) {

            Filter filter = filters.get(i);

            assertEquals(
                    expected.get(i),
                    ids(asAdmin(() -> queries.query(filter)))
            );
        }
    }

    @Test
    void shouldApplyInclusiveStartAndExclusiveEndTimeBounds() {

        Filter interval = new Filter(
                0, 20,
                null, null, null,
                RESOURCE, null,
                null, null,
                TIME.plusSeconds(1),
                TIME.plusSeconds(2)
        );

        assertEquals(
                List.of(third, second),
                ids(asAdmin(() -> queries.query(interval)))
        );

        Filter lowerOnly = new Filter(
                0, 20,
                null, null, null,
                RESOURCE, null,
                null, null,
                TIME.plusSeconds(2),
                null
        );

        assertEquals(
                List.of(fourth),
                ids(asAdmin(() -> queries.query(lowerOnly)))
        );

        Filter upperOnly = new Filter(
                0, 20,
                null, null, null,
                RESOURCE, null,
                null, null,
                null,
                TIME.plusSeconds(1)
        );

        assertEquals(
                List.of(first),
                ids(asAdmin(() -> queries.query(upperOnly)))
        );
    }

    @Test
    void shouldRejectInvalidPaginationIdentityAndTimestampFilters() {

        List<Runnable> invalid = List.of(

                () -> filter(-1, 20),
                () -> filter(1001, 20),
                () -> filter(0, 0),
                () -> filter(0, 101),

                () -> new Filter(
                        0, 20,
                        null, 0L, null,
                        RESOURCE, null,
                        null, null, null, null
                ),

                () -> new Filter(
                        0, 20,
                        AuditActorType.SYSTEM,
                        operator.getId(), null,
                        RESOURCE, null,
                        null, null, null, null
                ),

                () -> new Filter(
                        0, 20,
                        null, null, " ",
                        RESOURCE, null,
                        null, null, null, null
                ),

                () -> new Filter(
                        0, 20,
                        null, null, "A".repeat(101),
                        RESOURCE, null,
                        null, null, null, null
                ),

                () -> new Filter(
                        0, 20,
                        null, null, "A\nB",
                        RESOURCE, null,
                        null, null, null, null
                ),

                () -> new Filter(
                        0, 20,
                        null, null, null,
                        RESOURCE, null,
                        null, new UUID(0L, 0L),
                        null, null
                ),

                () -> new Filter(
                        0, 20,
                        null, null, null,
                        RESOURCE, null,
                        null, null,
                        TIME.plusNanos(1), null
                ),

                () -> new Filter(
                        0, 20,
                        null, null, null,
                        RESOURCE, null,
                        null, null,
                        TIME, TIME
                ),

                () -> new Filter(
                        0, 20,
                        null, null, null,
                        RESOURCE, null,
                        null, null,
                        TIME.plusSeconds(1), TIME
                )
        );

        for (Runnable operation : invalid) {

            var failure = assertThrows(
                    ResponseStatusException.class,
                    operation::run
            );

            assertEquals(
                    HttpStatus.BAD_REQUEST,
                    failure.getStatusCode()
            );
        }
    }

    @Test
    void shouldTreatFilterInputAsLiteralDataAndReturnEmptySlice() {

        Filter probe = new Filter(
                0, 20,
                null, null,
                "TEST_ACTION_B' OR '1'='1",
                RESOURCE, null,
                null, null, null, null
        );

        var result = asAdmin(
                () -> queries.query(probe)
        );

        assertTrue(result.content().isEmpty());
        assertFalse(result.hasNext());

        assertEquals(
                4L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE resource_type = ?
                        """,
                        Long.class,
                        RESOURCE
                )
        );
    }

    @Test
    void shouldRetrieveAuditDetailAndSanitizeHistoricalContentWithoutMutation() {

        String before = stored(second);

        assertNotNull(before);

        assertTrue(
                before.contains("synthetic-hidden")
        );

        var detail = asAdmin(
                () -> queries.detail(second)
        );

        assertEquals(
                second,
                detail.summary().auditId()
        );

        assertEquals(
                operator.getId(),
                detail.summary().actorUserId()
        );

        assertEquals(
                "TEST_ACTION_B",
                detail.summary().action()
        );

        assertEquals(
                correlation,
                detail.summary().correlationId()
        );

        assertEquals(
                TIME.plusSeconds(1),
                detail.summary().occurredAt()
        );

        assertEquals(
                "[REDACTED]",
                detail.summary().description()
        );

        assertEquals(
                "[REDACTED]",
                detail.previousState().get("password")
        );

        assertEquals(
                true,
                detail.previousState().get("enabled")
        );

        assertEquals(
                "[REDACTED]",
                detail.newState().get("errorMessage")
        );

        assertEquals(
                "RUNNING",
                detail.newState().get("status")
        );

        assertEquals(
                7L,
                ((Number) detail.metadata()
                        .get("fencingToken")).longValue()
        );

        Map<?, ?> nested =
                (Map<?, ?>) detail.metadata().get("nested");

        assertEquals(
                "[REDACTED]",
                nested.get("accessToken")
        );

        assertEquals("RUNNING", nested.get("status"));

        assertFalse(detail.contentOmitted());

        assertFalse(
                detail.toString().contains("synthetic-hidden")
        );

        assertThrows(
                UnsupportedOperationException.class,
                () -> detail.metadata().clear()
        );

        assertThrows(
                UnsupportedOperationException.class,
                nested::clear
        );

        assertEquals(before, stored(second));

        assertEquals(
                4L,
                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE resource_type = ?
                        """,
                        Long.class,
                        RESOURCE
                )
        );
    }

    @Test
    void shouldOmitHistoricalContentWhenRedactionExceedsSizeLimit() {

        String metadata = "{\"entries\":["

                + String.join(
                        ",",
                        Collections.nCopies(
                                800,
                                "{\"password\":\"\"}"
                        )
                )

                + "]}";

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE audit_logs
                        SET metadata = CAST(? AS jsonb)
                        WHERE audit_id = ?
                          AND resource_type = ?
                        """,
                        metadata,
                        second,
                        RESOURCE
                )
        );

        String before = stored(second);

        var detail = asAdmin(
                () -> queries.detail(second)
        );

        assertEquals(
                second,
                detail.summary().auditId()
        );

        assertTrue(detail.contentOmitted());

        assertNull(detail.previousState());
        assertNull(detail.newState());

        assertEquals(
                Map.of(),
                detail.metadata()
        );

        assertEquals(before, stored(second));
    }

    @Test
    void shouldRejectMissingAndInvalidAuditIdentities() {

        var missing = assertThrows(
                ResponseStatusException.class,

                () -> asAdmin(
                        () -> queries.detail(UUID.randomUUID())
                )
        );

        assertEquals(
                HttpStatus.NOT_FOUND,
                missing.getStatusCode()
        );

        var invalid = assertThrows(
                ResponseStatusException.class,

                () -> asAdmin(
                        () -> queries.detail(new UUID(0L, 0L))
                )
        );

        assertEquals(
                HttpStatus.BAD_REQUEST,
                invalid.getStatusCode()
        );
    }

    @Test
    void shouldRejectNonAdministratorsAndDemotedAdministratorAuthority() {

        assertThrows(
                AccessDeniedException.class,

                () -> as(
                        operator,
                        UserRole.OPERATOR,
                        () -> queries.query(filter(0, 20))
                )
        );

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE app_users
                        SET role = 'OPERATOR',
                            version = version + 1
                        WHERE id = ?
                        """,
                        administrator.getId()
                )
        );

        assertThrows(
                AccessDeniedException.class,

                () -> asAdmin(
                        () -> queries.query(filter(0, 20))
                )
        );

        assertThrows(
                AccessDeniedException.class,

                () -> asAdmin(
                        () -> queries.detail(second)
                )
        );
    }

    @Test
    void shouldRejectDisabledAdministratorForListAndDetail() {

        assertEquals(
                1,
                jdbc.update(
                        """
                        UPDATE app_users
                        SET enabled = false,
                            version = version + 1
                        WHERE id = ?
                        """,
                        administrator.getId()
                )
        );

        assertThrows(
                AccessDeniedException.class,

                () -> asAdmin(
                        () -> queries.query(filter(0, 20))
                )
        );

        assertThrows(
                AccessDeniedException.class,

                () -> asAdmin(
                        () -> queries.detail(second)
                )
        );
    }

    @Autowired
    private WebApplicationContext webContext;

    @Autowired
    private JwtService tokens;

    private MockMvc mvc() {

        return MockMvcBuilders
                .webAppContextSetup(webContext)
                .apply(springSecurity())
                .build();
    }

    private String bearer(AppUser actor) {

        return "Bearer " + tokens.issueAccessToken(actor)
                .getTokenValue();
    }

    @Test
    void shouldExposeAdministrativeAuditListWithDefaultPagination()
            throws Exception {

        mvc().perform(
                get("/api/admin/audit-logs")
                        .param("resourceType", RESOURCE)
                        .header("Authorization",
                                bearer(administrator))
        )
                .andExpect(status().isOk())
                .andExpect(header().string(
                        "Cache-Control", "no-store"))
                .andExpect(jsonPath("$.page").value(0))
                .andExpect(jsonPath("$.size").value(20))
                .andExpect(jsonPath("$.content.length()").value(4))
                .andExpect(jsonPath("$.hasNext").value(false))
                .andExpect(jsonPath("$.hasPrevious").value(false))
                .andExpect(jsonPath("$.content[0].auditId")
                        .value(fourth.toString()))
                .andExpect(jsonPath("$.content[0].description")
                        .value("[REDACTED]"))
                .andExpect(jsonPath("$.content[0].metadata")
                        .doesNotExist())
                .andExpect(jsonPath("$.content[0].ipAddress")
                        .doesNotExist())
                .andExpect(jsonPath("$.content[0].userAgent")
                        .doesNotExist());
    }

    @Test
    void shouldApplyCombinedHttpAuditFilters()
            throws Exception {

        mvc().perform(
                get("/api/admin/audit-logs")
                        .header("Authorization",
                                bearer(administrator))
                        .param("page", "0")
                        .param("size", "1")
                        .param("actorType", "USER")
                        .param("actorUserId",
                                operator.getId().toString())
                        .param("action", "TEST_ACTION_B")
                        .param("resourceType", RESOURCE)
                        .param("resourceId", "resource-b")
                        .param("outcome", "DENIED")
                        .param("correlationId",
                                correlation.toString())
                        .param("from",
                                TIME.plusSeconds(1).toString())
                        .param("to",
                                TIME.plusSeconds(2).toString())
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(1))
                .andExpect(jsonPath("$.content[0].auditId")
                        .value(second.toString()))
                .andExpect(jsonPath("$.hasNext").value(false));
    }

    @Test
    void shouldExposeDeterministicHttpPagination()
            throws Exception {

        var client = mvc();

        String authorization = bearer(administrator);

        client.perform(
                get("/api/admin/audit-logs")
                        .header("Authorization", authorization)
                        .param("resourceType", RESOURCE)
                        .param("size", "2")
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content[0].auditId")
                        .value(fourth.toString()))
                .andExpect(jsonPath("$.content[1].auditId")
                        .value(third.toString()))
                .andExpect(jsonPath("$.hasNext").value(true));

        client.perform(
                get("/api/admin/audit-logs")
                        .header("Authorization", authorization)
                        .param("resourceType", RESOURCE)
                        .param("page", "1")
                        .param("size", "2")
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content[0].auditId")
                        .value(second.toString()))
                .andExpect(jsonPath("$.content[1].auditId")
                        .value(first.toString()))
                .andExpect(jsonPath("$.hasNext").value(false))
                .andExpect(jsonPath("$.hasPrevious").value(true));
    }

    @Test
    void shouldExposeSanitizedAuditDetailWithoutChangingStoredRecord()
            throws Exception {

        String before = stored(second);

        String response = mvc().perform(
                get("/api/admin/audit-logs/{id}", second)
                        .header("Authorization",
                                bearer(administrator))
        )
                .andExpect(status().isOk())
                .andExpect(header().string(
                        "Cache-Control", "no-store"))
                .andExpect(jsonPath("$.summary.auditId")
                        .value(second.toString()))
                .andExpect(jsonPath("$.previousState.password")
                        .value("[REDACTED]"))
                .andExpect(jsonPath("$.newState.errorMessage")
                        .value("[REDACTED]"))
                .andExpect(jsonPath("$.metadata.nested.accessToken")
                        .value("[REDACTED]"))
                .andExpect(jsonPath("$.metadata.fencingToken")
                        .value(7))
                .andExpect(jsonPath("$.contentOmitted").value(false))
                .andExpect(jsonPath("$.summary.userAgent")
                        .doesNotExist())
                .andReturn()
                .getResponse()
                .getContentAsString();

        assertFalse(response.contains("synthetic-hidden"));
        assertEquals(before, stored(second));
    }

    @Test
    void shouldRejectMalformedUnknownAndRepeatedHttpAuditParameters()
            throws Exception {

        String[][] invalid = {

                {"unknown", "test"},
                {"page", "-1"},
                {"page", "1001"},
                {"page", "2147483648"},
                {"size", "0"},
                {"size", "101"},
                {"size", ""},
                {"size", " 20"},
                {"actorType", "invalid"},
                {"actorUserId", "0"},
                {"actorUserId", "9223372036854775808"},
                {"outcome", "invalid"},
                {"action", " "},
                {"correlationId", "1-1-1-1-1"},
                {"correlationId", "invalid"},
                {"from", "2026-02-30T00:00:00Z"},
                {"from", "2026-12-28T24:00:00Z"},
                {"from", "2026-12-28T08:00:00.0000001Z"}
        };

        var client = mvc();

        String authorization = bearer(administrator);

        for (String[] pair : invalid) {

            client.perform(
                    get("/api/admin/audit-logs")
                            .header("Authorization", authorization)
                            .param(pair[0], pair[1])
            ).andExpect(status().isBadRequest());
        }

        client.perform(
                get("/api/admin/audit-logs")
                        .header("Authorization", authorization)
                        .param("size", "10", "20")
        ).andExpect(status().isBadRequest());

        client.perform(
                get("/api/admin/audit-logs")
                        .header("Authorization", authorization)
                        .param("from", TIME.toString())
                        .param("to", TIME.toString())
        ).andExpect(status().isBadRequest());
    }

    @Test
    void shouldRejectInvalidAndMissingHttpAuditDetailIdentities()
            throws Exception {

        var client = mvc();

        String authorization = bearer(administrator);

        for (String id : List.of(
                "invalid",
                "1-1-1-1-1",
                "00000000-0000-0000-0000-000000000000"
        )) {

            client.perform(
                    get("/api/admin/audit-logs/{id}", id)
                            .header("Authorization", authorization)
            ).andExpect(status().isBadRequest());
        }

        client.perform(
                get("/api/admin/audit-logs/{id}", UUID.randomUUID())
                        .header("Authorization", authorization)
        ).andExpect(status().isNotFound());

        client.perform(
                get("/api/admin/audit-logs/{id}", first)
                        .header("Authorization", authorization)
                        .param("page", "0")
        ).andExpect(status().isBadRequest());
    }

    @Test
    void shouldRestrictAuditHttpEndpointsToAuthenticatedAdministrators()
            throws Exception {

        var client = mvc();

        AppUser viewer = user(UserRole.VIEWER);

        for (String path : List.of(
                "/api/admin/audit-logs",
                "/api/admin/audit-logs/" + first
        )) {

            client.perform(get(path))
                    .andExpect(status().isUnauthorized());

            client.perform(
                    get(path).header(
                            "Authorization", "Bearer invalid-token"
                    )
            ).andExpect(status().isUnauthorized());

            for (AppUser actor : List.of(operator, viewer)) {

                client.perform(
                        get(path).header(
                                "Authorization", bearer(actor)
                        )
                ).andExpect(status().isForbidden());
            }
        }
    }

    @Test
    void shouldRejectStaleAdministratorAuthoritiesAtHttpBoundary()
            throws Exception {

        var client = mvc();

        assertEquals(1, jdbc.update(
                """
                UPDATE app_users
                SET role = 'OPERATOR', version = version + 1
                WHERE id = ?
                """,
                administrator.getId()
        ));

        for (String path : List.of(
                "/api/admin/audit-logs",
                "/api/admin/audit-logs/" + first
        )) {

            client.perform(
                    get(path).with(
                            jwt().jwt(t -> t.subject(
                                    administrator.getId().toString()
                            )).authorities(
                                    new SimpleGrantedAuthority(
                                            "ROLE_ADMIN"
                                    )
                            )
                    )
            ).andExpect(status().isForbidden());
        }

        assertEquals(1, jdbc.update(
                """
                UPDATE app_users
                SET role = 'ADMIN', enabled = false,
                    version = version + 1
                WHERE id = ?
                """,
                administrator.getId()
        ));

        for (String path : List.of(
                "/api/admin/audit-logs",
                "/api/admin/audit-logs/" + first
        )) {

            client.perform(
                    get(path).with(
                            jwt().jwt(t -> t.subject(
                                    administrator.getId().toString()
                            )).authorities(
                                    new SimpleGrantedAuthority(
                                            "ROLE_ADMIN"
                                    )
                            )
                    )
            ).andExpect(status().isForbidden());
        }
    }

    private long historyAccessCount(AppUser actor) {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_user_id = ?
                  AND action IN (
                      'AUDIT_LIST_ACCESSED',
                      'AUDIT_DETAILS_ACCESSED'
                  )
                """,
                Long.class,
                actor.getId()
        );
    }

    @Test
    void shouldCommitMinimalAuditHistoryListAndDetailAccessRecords()
            throws Exception {

        var client = mvc();

        String authorization = bearer(administrator);
        String before = stored(second);

        client.perform(
                get("/api/admin/audit-logs")
                        .header("Authorization", authorization)
                        .param("resourceType", RESOURCE)
                        .param("resourceId", "resource-b")
        )
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content.length()").value(1));

        client.perform(
                get("/api/admin/audit-logs/{id}", second)
                        .header("Authorization", authorization)
        ).andExpect(status().isOk());

        assertFalse(
                TransactionSynchronizationManager
                        .isActualTransactionActive()
        );

        assertEquals(2L, historyAccessCount(administrator));

        assertEquals(1L, jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_user_id = ?
                  AND actor_identifier = ?
                  AND actor_type = 'USER'
                  AND resource_type = 'AUDIT'
                  AND action = 'AUDIT_LIST_ACCESSED'
                  AND resource_id IS NULL
                  AND outcome = 'SUCCESS'
                  AND previous_state IS NULL
                  AND new_state IS NULL
                  AND metadata = '{"returnedCount":1}'::jsonb
                """,
                Long.class,
                administrator.getId(),
                "user:" + administrator.getId()
        ));

        assertEquals(1L, jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_user_id = ?
                  AND actor_type = 'USER'
                  AND resource_type = 'AUDIT'
                  AND action = 'AUDIT_DETAILS_ACCESSED'
                  AND resource_id = ?
                  AND outcome = 'SUCCESS'
                  AND previous_state IS NULL
                  AND new_state IS NULL
                  AND metadata = '{"returnedCount":1}'::jsonb
                """,
                Long.class,
                administrator.getId(),
                second.toString()
        ));

        var records = jdbc.queryForList(
                """
                SELECT to_jsonb(a)::text
                FROM audit_logs a
                WHERE actor_user_id = ?
                  AND action IN (
                      'AUDIT_LIST_ACCESSED',
                      'AUDIT_DETAILS_ACCESSED'
                  )
                """,
                String.class,
                administrator.getId()
        );

        assertEquals(2, records.size());

        for (String record : records) {
            assertFalse(record.contains("synthetic-hidden"));
            assertFalse(record.contains("resource-b"));
            assertFalse(record.contains(RESOURCE));
            assertFalse(record.contains(authorization.substring(7)));
            assertFalse(record.contains(administrator.getEmail()));
            assertFalse(record.contains("/api/admin/audit-logs"));
        }

        assertEquals(before, stored(second));
    }

    @Test
    void shouldAuditEmptyHistoryAccessWithoutRecursiveInsertion()
            throws Exception {

        var client = mvc();
        String authorization = bearer(administrator);

        for (int expected = 0; expected < 2; expected++) {

            client.perform(
                    get("/api/admin/audit-logs")
                            .header("Authorization", authorization)
                            .param("resourceType", "AUDIT")
                            .param("actorUserId",
                                    administrator.getId().toString())
            )
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.content.length()")
                            .value(expected));

            assertEquals(
                    expected + 1L,
                    historyAccessCount(administrator)
            );
        }

        assertEquals(1L, jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM audit_logs
                WHERE actor_user_id = ?
                  AND action = 'AUDIT_LIST_ACCESSED'
                  AND metadata = '{"returnedCount":0}'::jsonb
                """,
                Long.class,
                administrator.getId()
        ));
    }

    @Test
    void shouldNotAuditInvalidOrMissingHistoryRequestsAsSuccess()
            throws Exception {

        var client = mvc();
        String authorization = bearer(administrator);

        client.perform(
                get("/api/admin/audit-logs")
                        .header("Authorization", authorization)
                        .param("size", "101")
        ).andExpect(status().isBadRequest());

        client.perform(
                get("/api/admin/audit-logs/invalid")
                        .header("Authorization", authorization)
        ).andExpect(status().isBadRequest());

        client.perform(
                get("/api/admin/audit-logs/{id}", UUID.randomUUID())
                        .header("Authorization", authorization)
        ).andExpect(status().isNotFound());

        assertEquals(0L, historyAccessCount(administrator));
    }

    @Test
    void shouldAuditHistoryAuthorizationDenialsExactlyOnce()
            throws Exception {

        var client = mvc();

        assertEquals(1, jdbc.update(
                """
                UPDATE app_users
                SET role = 'OPERATOR', version = version + 1
                WHERE id = ?
                """,
                administrator.getId()
        ));

        for (String path : List.of(
                "/api/admin/audit-logs",
                "/api/admin/audit-logs/" + second
        )) {

            client.perform(
                    get(path).header(
                            "Authorization", bearer(operator)
                    )
            ).andExpect(status().isForbidden());

            client.perform(
                    get(path).with(
                            jwt().jwt(t -> t.subject(
                                    administrator.getId().toString()
                            )).authorities(
                                    new SimpleGrantedAuthority(
                                            "ROLE_ADMIN"
                                    )
                            )
                    )
            ).andExpect(status().isForbidden());
        }

        for (AppUser actor : List.of(operator, administrator)) {

            assertEquals(0L, historyAccessCount(actor));

            for (String operation : List.of(
                    "AUDIT_LIST", "AUDIT_DETAILS"
            )) {

                assertEquals(1L, jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM audit_logs
                        WHERE actor_user_id = ?
                          AND action = 'PRIVILEGED_ACCESS_DENIED'
                          AND outcome = 'DENIED'
                          AND resource_id IS NULL
                          AND metadata = jsonb_build_object(
                              'operation', CAST(? AS text),
                              'httpStatus', 403
                          )
                        """,
                        Long.class,
                        actor.getId(),
                        operation
                ));
            }

            assertEquals(2L, jdbc.queryForObject(
                    """
                    SELECT COUNT(*)
                    FROM audit_logs
                    WHERE actor_user_id = ?
                      AND action = 'PRIVILEGED_ACCESS_DENIED'
                    """,
                    Long.class,
                    actor.getId()
            ));
        }
    }

    @Test
    void shouldPreventAuditDisclosureWhenAccessPersistenceFailsAndRecover()
            throws Exception {

        requireTestDatabase();

        assertFalse(
                TransactionSynchronizationManager
                        .isActualTransactionActive()
        );

        String constraint = "test_audit_history_access_rejection";

        assertEquals(0L, jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM pg_constraint
                WHERE conrelid = 'audit_logs'::regclass
                  AND conname = ?
                """,
                Long.class,
                constraint
        ));

        jdbc.execute(
                """
                ALTER TABLE audit_logs
                ADD CONSTRAINT test_audit_history_access_rejection
                CHECK (
                    action NOT IN (
                        'AUDIT_LIST_ACCESSED',
                        'AUDIT_DETAILS_ACCESSED'
                    )
                    OR actor_user_id IS DISTINCT FROM %d
                )
                """.formatted(administrator.getId())
        );

        var client = mvc();
        String authorization = bearer(administrator);

        try {

            for (String path : List.of(
                    "/api/admin/audit-logs",
                    "/api/admin/audit-logs/" + second
            )) {

                String response = client.perform(
                        get(path).header(
                                "Authorization", authorization
                        )
                )
                        .andExpect(status().isServiceUnavailable())
                        .andReturn().getResponse()
                        .getContentAsString();

                assertFalse(response.contains("TEST_ACTION_B"));
                assertFalse(response.contains("synthetic-hidden"));
                assertFalse(response.contains(constraint));
            }

            assertEquals(0L, historyAccessCount(administrator));

        } finally {

            requireTestDatabase();

            jdbc.execute(
                    """
                    ALTER TABLE audit_logs
                    DROP CONSTRAINT test_audit_history_access_rejection
                    """
            );
        }

        client.perform(
                get("/api/admin/audit-logs")
                        .header("Authorization", authorization)
                        .param("resourceType", RESOURCE)
        ).andExpect(status().isOk());

        client.perform(
                get("/api/admin/audit-logs/{id}", second)
                        .header("Authorization", authorization)
        ).andExpect(status().isOk());

        assertEquals(2L, historyAccessCount(administrator));
    }
}
