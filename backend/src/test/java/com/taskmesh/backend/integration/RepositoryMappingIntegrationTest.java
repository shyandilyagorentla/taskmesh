package com.taskmesh.backend.integration;

import org.springframework.test.context.ActiveProfiles;

import com.taskmesh.backend.repository.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.data.repository.Repository;

import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

@ActiveProfiles("test")
@SpringBootTest
class RepositoryMappingIntegrationTest {

    @Autowired
    private ApplicationContext applicationContext;

    static Stream<Class<?>> repositoryClasses() {
        return Stream.of(
                AppUserRepository.class,
                JobRepository.class,
                JobScheduleRepository.class,
                JobExecutionRepository.class,
                WorkerRepository.class,
                ExecutionAttemptRepository.class,
                ExecutionLeaseRepository.class,
                JobDependencyRepository.class,
                ExecutionLogRepository.class,
                AuditLogRepository.class,
                OutboxEventRepository.class,
                ProcessedEventRepository.class
        );
    }

    @ParameterizedTest
    @MethodSource("repositoryClasses")
    void shouldRegisterRepository(
            Class<?> repositoryClass
    ) {
        Object repository =
                applicationContext.getBean(
                        repositoryClass
                );

        assertNotNull(repository);

        assertTrue(
                repositoryClass.isInstance(repository)
        );
    }

    @Test
    void shouldRegisterExactlyTwelveRepositories() {

        assertEquals(
                12,
                applicationContext
                        .getBeansOfType(Repository.class)
                        .size()
        );
    }
}
