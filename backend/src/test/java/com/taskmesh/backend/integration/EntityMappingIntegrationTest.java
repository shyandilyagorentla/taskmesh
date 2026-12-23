package com.taskmesh.backend.integration;

import org.springframework.test.context.ActiveProfiles;

import com.taskmesh.backend.entity.*;

import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.metamodel.EntityType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

@ActiveProfiles("test")
@SpringBootTest
class EntityMappingIntegrationTest {

    @Autowired
    private EntityManagerFactory entityManagerFactory;

    static Stream<Class<?>> entityClasses() {
        return Stream.of(
                AppUser.class,
                Job.class,
                JobSchedule.class,
                JobExecution.class,
                Worker.class,
                ExecutionAttempt.class,
                ExecutionLease.class,
                JobDependency.class,
                ExecutionLog.class,
                AuditLog.class,
                OutboxEvent.class,
                ProcessedEvent.class
        );
    }

    @Test
    void shouldInitializeEntityManagerFactory() {
        assertNotNull(entityManagerFactory);
        assertTrue(entityManagerFactory.isOpen());
    }

    @Test
    void shouldRegisterExactlyTwelveEntities() {
        assertEquals(
                12,
                entityManagerFactory
                        .getMetamodel()
                        .getEntities()
                        .size()
        );
    }

    @ParameterizedTest
    @MethodSource("entityClasses")
    void shouldRegisterEachEntity(
            Class<?> entityClass
    ) {
        assertNotNull(
                entityManagerFactory
                        .getMetamodel()
                        .entity(entityClass)
        );
    }

    @Test
    void shouldRegisterAllExpectedEntityNames() {

        Set<String> expected = entityClasses()
                .map(Class::getSimpleName)
                .collect(Collectors.toSet());

        Set<String> actual = entityManagerFactory
                .getMetamodel()
                .getEntities()
                .stream()
                .map(EntityType::getName)
                .collect(Collectors.toSet());

        assertEquals(expected, actual);
    }

    @Test
    void shouldRegisterVersionedMappedSuperclass() {
        assertNotNull(
                entityManagerFactory
                        .getMetamodel()
                        .managedType(
                                AbstractVersionedEntity.class
                        )
        );
    }

    @Test
    void shouldRegisterAppendOnlyMappedSuperclass() {
        assertNotNull(
                entityManagerFactory
                        .getMetamodel()
                        .managedType(
                                AbstractAppendOnlyEntity.class
                        )
        );
    }
}
