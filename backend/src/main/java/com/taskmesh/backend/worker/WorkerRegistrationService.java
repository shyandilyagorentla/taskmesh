package com.taskmesh.backend.worker;

import com.taskmesh.backend.entity.Worker;
import com.taskmesh.backend.repository.WorkerRepository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

@Service
public class WorkerRegistrationService {

    private static final String INSERT_SQL = """
            INSERT INTO workers (
                worker_id,
                instance_id,
                worker_name,
                hostname,
                status,
                software_version,
                max_concurrent_jobs,
                active_jobs,
                heartbeat_interval_seconds,
                supported_job_types,
                metadata
            )
            VALUES (
                ?, ?, ?, ?, 'REGISTERING', ?,
                ?, 0, ?, CAST(? AS jsonb), '{}'::jsonb
            )
            ON CONFLICT DO NOTHING
            """;

    private final JdbcTemplate jdbcTemplate;

    private final WorkerRepository repository;

    public WorkerRegistrationService(
            JdbcTemplate jdbcTemplate,
            WorkerRepository repository
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.repository = repository;
    }

    public static final class RegistrationConflictException
            extends RuntimeException {

        public RegistrationConflictException() {
            super("Worker registration conflicts with existing identity");
        }
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public WorkerRegistrationResponse register(
            WorkerRegistrationRequest request
    ) {

        var jobTypes = request.supportedJobTypes()
                .stream()
                .distinct()
                .sorted()
                .toList();

        String jobTypesJson = jobTypes.stream()
                .map(type -> "\"" + type.name() + "\"")
                .collect(
                        Collectors.joining(",", "[", "]")
                );

        jdbcTemplate.update(
                INSERT_SQL,
                request.workerId(),
                request.instanceId(),
                request.workerName(),
                request.hostname(),
                request.softwareVersion(),
                request.maxConcurrentJobs(),
                request.heartbeatIntervalSeconds(),
                jobTypesJson
        );

        Worker worker = repository
                .findByWorkerId(request.workerId())
                .orElseThrow(
                        RegistrationConflictException::new
                );

        boolean identical =
                worker.getInstanceId().equals(
                        request.instanceId()
                )
                && worker.getWorkerName().equals(
                        request.workerName()
                )
                && Objects.equals(
                        worker.getHostname(),
                        request.hostname()
                )
                && worker.getSoftwareVersion().equals(
                        request.softwareVersion()
                )
                && worker.getMaxConcurrentJobs()
                        == request.maxConcurrentJobs()
                && worker.getHeartbeatIntervalSeconds()
                        == request.heartbeatIntervalSeconds()
                && worker.getSupportedJobTypes()
                        .stream()
                        .sorted()
                        .toList()
                        .equals(jobTypes);

        if (!identical) {

            throw new RegistrationConflictException();
        }

        return new WorkerRegistrationResponse(
                worker.getId(),
                worker.getWorkerId(),
                worker.getInstanceId(),
                worker.getWorkerName(),
                worker.getStatus(),
                worker.getMaxConcurrentJobs(),
                worker.getActiveJobs(),
                worker.getHeartbeatIntervalSeconds(),
                List.copyOf(
                        worker.getSupportedJobTypes()
                ),
                worker.getRegisteredAt()
        );
    }
}
