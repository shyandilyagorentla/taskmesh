package com.taskmesh.common.execution;

import com.taskmesh.common.execution.WorkerExecutionLogReceipt.Acknowledgment;
import com.taskmesh.common.execution.WorkerExecutionLogReceipt.Disposition;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkerExecutionLogReceiptCodecTest {

    private final WorkerExecutionLogReceiptCodec codec =
            new WorkerExecutionLogReceiptCodec();

    private final WorkerExecutionLogReceipt request =
            new WorkerExecutionLogReceipt(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    20L,
                    42L,
                    1,
                    "worker-1",
                    UUID.randomUUID(),
                    100L,
                    4L
            );

    private String json() {

        return new String(
                codec.encode(request),
                StandardCharsets.UTF_8
        );
    }

    private byte[] bytes(String value) {

        return value.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void shouldRoundTripIdentityOnlyReceipt() {

        assertEquals(
                request,
                codec.decode(codec.encode(request))
        );

        assertFalse(json().contains("message"));
        assertFalse(json().contains("context"));
        assertFalse(json().contains("payload"));
        assertFalse(json().contains("logs"));
    }

    @Test
    void shouldRoundTripAcknowledgmentsAndRejectUnexpectedBatch() {

        for (var disposition : Disposition.values()) {

            var acknowledgment = new Acknowledgment(
                    request.batchId(),
                    disposition
            );

            byte[] encoded =
                    codec.encodeAcknowledgment(acknowledgment);

            assertEquals(
                    acknowledgment,
                    codec.decodeAcknowledgment(
                            encoded,
                            request.batchId()
                    )
            );

            assertThrows(
                    IllegalArgumentException.class,
                    () -> codec.decodeAcknowledgment(
                            encoded,
                            UUID.randomUUID()
                    )
            );
        }

        String malformed = """
                {"batchId":"%s","disposition":"UNKNOWN"}
                """.formatted(request.batchId());

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decodeAcknowledgment(
                        bytes(malformed),
                        request.batchId()
                )
        );
    }

    @Test
    void shouldRejectDuplicateUnknownMissingAndTrailingFields() {

        String valid = json();

        for (String invalid : List.of(

                valid.replaceFirst(
                        "\\{",
                        "{\"unknown\":true,"
                ),

                valid.replaceFirst(
                        "\\{",
                        "{\"jobId\":20,"
                ),

                valid.replace(
                        "\"protocolVersion\":1,",
                        ""
                ),

                valid + "{}",

                "null",

                "[]"
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> codec.decode(bytes(invalid))
            );
        }

        String ack = new String(
                codec.encodeAcknowledgment(
                        new Acknowledgment(
                                request.batchId(),
                                Disposition.DURABLY_RECEIVED
                        )
                ),
                StandardCharsets.UTF_8
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decodeAcknowledgment(
                        bytes(ack + "{}"),
                        request.batchId()
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decodeAcknowledgment(
                        bytes(ack.replaceFirst(
                                "\\{",
                                "{\"unexpected\":true,"
                        )),
                        request.batchId()
                )
        );
    }

    @Test
    void shouldRejectInvalidIdentityAndNumericRepresentations() {

        String valid = json();

        for (String invalid : List.of(

                valid.replace(
                        "\"protocolVersion\":1",
                        "\"protocolVersion\":2"
                ),

                valid.replace(
                        "\"jobId\":20",
                        "\"jobId\":\"20\""
                ),

                valid.replace(
                        "\"jobId\":20",
                        "\"jobId\":20.0"
                ),

                valid.replace(
                        "\"attemptNumber\":1",
                        "\"attemptNumber\":12"
                ),

                valid.replace(
                        "\"fencingToken\":100",
                        "\"fencingToken\":0"
                ),

                valid.replace(
                        request.batchId().toString(),
                        "00000000-0000-0000-0000-000000000000"
                ),

                valid.replace(
                        request.batchId().toString(),
                        "1-1-1-1-1"
                )
        )) {

            assertNotEquals(valid, invalid);

            assertThrows(
                    IllegalArgumentException.class,
                    () -> codec.decode(bytes(invalid))
            );
        }
    }

    @Test
    void shouldRejectOversizedInvalidUtf8AndDeeplyNestedBodies() {

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(new byte[4097])
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(new byte[0])
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        new byte[]{(byte) 0xC3, 0x28}
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        bytes(
                                "[".repeat(100)
                                + "0"
                                + "]".repeat(100)
                        )
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decodeAcknowledgment(
                        new byte[1025],
                        request.batchId()
                )
        );
    }
}
