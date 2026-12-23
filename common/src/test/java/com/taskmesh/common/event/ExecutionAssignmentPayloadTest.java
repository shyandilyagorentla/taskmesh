package com.taskmesh.common.event;

import com.taskmesh.common.domain.JobType;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionAssignmentPayloadTest {

    private static final UUID EXECUTION_ID =
            UUID.randomUUID();

    private static final UUID INSTANCE_ID =
            UUID.randomUUID();

    private ExecutionAssignmentPayload assignment() {

        return new ExecutionAssignmentPayload(
                EXECUTION_ID,
                15L,
                "worker-1",
                INSTANCE_ID,
                JobType.SIMULATION,
                3L
        );
    }

    private Map<String, Object> modified(
            String field,
            Object value
    ) {

        var payload = new HashMap<>(
                assignment().toPayload()
        );

        payload.put(field, value);

        return payload;
    }

    @Test
    void shouldRoundTripAssignmentPayload() {

        var original = assignment();

        var restored =
                ExecutionAssignmentPayload.fromPayload(
                        original.toPayload()
                );

        assertEquals(original, restored);

        assertEquals(
                EXECUTION_ID.toString(),
                original.toPayload().get("executionId")
        );

        assertEquals(
                INSTANCE_ID.toString(),
                original.toPayload()
                        .get("workerInstanceId")
        );

        assertEquals(
                "SIMULATION",
                original.toPayload().get("jobType")
        );

        assertEquals(6, original.toPayload().size());
    }

    @Test
    void shouldMatchCurrentWorkerIdentity() {

        assertTrue(
                assignment().targets(
                        "worker-1",
                        INSTANCE_ID
                )
        );

        assertFalse(
                assignment().targets(
                        "worker-2",
                        INSTANCE_ID
                )
        );
    }

    @Test
    void shouldRejectStaleWorkerInstance() {

        assertFalse(
                assignment().targets(
                        "worker-1",
                        UUID.randomUUID()
                )
        );

        assertFalse(
                assignment().targets(
                        "worker-1",
                        null
                )
        );
    }

    @Test
    void shouldRejectMissingAndUnexpectedFields() {

        var missing = new HashMap<>(
                assignment().toPayload()
        );

        missing.remove("workerInstanceId");

        assertThrows(
                IllegalArgumentException.class,
                () -> ExecutionAssignmentPayload
                        .fromPayload(missing)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> ExecutionAssignmentPayload
                        .fromPayload(
                                modified("unexpected", true)
                        )
        );
    }

    @Test
    void shouldRejectInvalidExecutionAndInstanceUuids() {

        for (String field : List.of(
                "executionId",
                "workerInstanceId"
        )) {

            for (Object value : List.of(
                    "invalid",
                    "1-1-1-1-1",
                    "00000000-0000-0000-0000-000000000000",
                    "ABCDEF01-2345-6789-ABCD-EF0123456789",
                    123
            )) {

                assertThrows(
                        IllegalArgumentException.class,
                        () -> ExecutionAssignmentPayload
                                .fromPayload(
                                        modified(field, value)
                                )
                );
            }
        }
    }

    @Test
    void shouldRejectInvalidJobIdentifiers() {

        for (Object value : List.of(
                0,
                -1,
                "15",
                15.5,
                new BigDecimal("15.0"),
                BigInteger.valueOf(Long.MAX_VALUE)
                        .add(BigInteger.ONE)
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> ExecutionAssignmentPayload
                            .fromPayload(
                                    modified("jobId", value)
                            )
            );
        }
    }

    @Test
    void shouldAcceptValidIntegralNumericRepresentations() {

        for (Object value : List.of(
                15,
                15L,
                BigInteger.valueOf(15)
        )) {

            var restored =
                    ExecutionAssignmentPayload.fromPayload(
                            modified("jobId", value)
                    );

            assertEquals(15L, restored.jobId());
        }

        var initialVersion =
                ExecutionAssignmentPayload.fromPayload(
                        modified(
                                "expectedExecutionVersion",
                                0
                        )
                );

        assertEquals(
                0L,
                initialVersion.expectedExecutionVersion()
        );
    }

    @Test
    void shouldRejectInvalidExecutionVersions() {

        for (Object value : List.of(
                -1,
                "3",
                3.5,
                BigInteger.valueOf(Long.MAX_VALUE)
                        .add(BigInteger.ONE)
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> ExecutionAssignmentPayload
                            .fromPayload(
                                    modified(
                                            "expectedExecutionVersion",
                                            value
                                    )
                            )
            );
        }
    }

    @Test
    void shouldRejectInvalidWorkerIdsAndJobTypes() {

        for (String workerId : List.of(
                "",
                " ",
                "worker 1",
                "../worker",
                "worker:1",
                "a".repeat(101)
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> ExecutionAssignmentPayload
                            .fromPayload(
                                    modified("workerId", workerId)
                            )
            );
        }

        for (String jobType : List.of(
                "",
                "simulation",
                "UNKNOWN"
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> ExecutionAssignmentPayload
                            .fromPayload(
                                    modified("jobType", jobType)
                            )
            );
        }
    }

    @Test
    void shouldProduceImmutablePayloadAndRejectNullValues() {

        assertThrows(
                UnsupportedOperationException.class,
                () -> assignment().toPayload()
                        .put("jobId", 99L)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> ExecutionAssignmentPayload
                        .fromPayload(
                                modified("jobType", null)
                        )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new ExecutionAssignmentPayload(
                        null,
                        15L,
                        "worker-1",
                        INSTANCE_ID,
                        JobType.SIMULATION,
                        3L
                )
        );
    }
}
