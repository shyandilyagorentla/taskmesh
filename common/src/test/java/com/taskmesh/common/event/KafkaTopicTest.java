package com.taskmesh.common.event;

import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;

import java.nio.charset.StandardCharsets;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class KafkaTopicTest {

    @Test
    void shouldDefineSixUniqueKafkaTopics() {

        List<String> names =
                KafkaTopic.topicNames();

        assertEquals(6, names.size());

        assertEquals(
                names.size(),
                new HashSet<>(names).size()
        );
    }

    @Test
    void shouldUseVersionedTopicNamingConvention() {

        for (KafkaTopic topic : KafkaTopic.values()) {

            assertTrue(
                    topic.topicName().matches(
                            "taskmesh\\.[a-z-]+\\.v1"
                    )
            );

            assertTrue(
                    topic.topicName().length() <= 249
            );
        }
    }

    @Test
    void shouldResolveEveryTopicByItsCanonicalName() {

        for (KafkaTopic topic : KafkaTopic.values()) {

            assertSame(
                    topic,
                    KafkaTopic.fromName(
                            topic.topicName()
                    )
            );
        }
    }

    @Test
    void shouldRejectUnknownAndUnversionedTopicNames() {

        for (String name : List.of(
                "",
                "jobs",
                "taskmesh.jobs",
                "taskmesh.jobs.v2",
                "taskmesh.unknown.v1"
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> KafkaTopic.fromName(name)
            );
        }

        assertThrows(
                NullPointerException.class,
                () -> KafkaTopic.fromName(null)
        );
    }

    @Test
    void shouldDefineConsistentPartitionKeyContracts() {

        assertEquals(
                KafkaTopic.KeyType.JOB_ID,
                KafkaTopic.JOBS.keyType()
        );

        assertEquals(
                KafkaTopic.KeyType.SCHEDULE_ID,
                KafkaTopic.SCHEDULES.keyType()
        );

        assertEquals(
                KafkaTopic.KeyType.WORKER_ID,
                KafkaTopic.WORKERS.keyType()
        );

        for (KafkaTopic topic : List.of(
                KafkaTopic.EXECUTIONS,
                KafkaTopic.ASSIGNMENTS,
                KafkaTopic.WORKER_RESULTS
        )) {

            assertEquals(
                    KafkaTopic.KeyType.EXECUTION_UUID,
                    topic.keyType()
            );
        }

        assertThrows(
                UnsupportedOperationException.class,
                () -> KafkaTopic.topicNames().clear()
        );
    }

    @Test
    void shouldKeepProvisioningManifestSynchronized()
            throws Exception {

        var stream = getClass().getResourceAsStream(
                "/taskmesh-kafka-topics.txt"
        );

        assertNotNull(stream);

        try (
                var reader = new BufferedReader(
                        new InputStreamReader(
                                stream,
                                StandardCharsets.UTF_8
                        )
                )
        ) {

            List<String> manifest = reader.lines()
                    .map(String::trim)
                    .filter(line -> !line.isEmpty())
                    .toList();

            assertEquals(
                    KafkaTopic.topicNames(),
                    manifest
            );

            assertEquals(
                    Set.copyOf(KafkaTopic.topicNames()),
                    Set.copyOf(manifest)
            );
        }
    }
}
