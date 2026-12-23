package com.taskmesh.backend.repository;

import com.taskmesh.backend.entity.Worker;
import com.taskmesh.common.domain.WorkerStatus;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface WorkerRepository
        extends JpaRepository<Worker, Long> {

    Optional<Worker> findByWorkerId(
            String workerId
    );

    Optional<Worker> findByInstanceId(
            UUID instanceId
    );

    Optional<Worker> findByWorkerIdAndInstanceId(
            String workerId,
            UUID instanceId
    );

    boolean existsByWorkerId(String workerId);

    boolean existsByInstanceId(UUID instanceId);

    Page<Worker> findByStatus(
            WorkerStatus status,
            Pageable pageable
    );

    Page<Worker> findByStatusIn(
            Collection<WorkerStatus> statuses,
            Pageable pageable
    );

    Page<Worker> findByWorkerNameContainingIgnoreCase(
            String workerName,
            Pageable pageable
    );

    List<Worker>
    findByStatusInAndLastHeartbeatAtBeforeOrderByLastHeartbeatAtAscIdAsc(
            Collection<WorkerStatus> statuses,
            Instant threshold,
            Pageable pageable
    );

    List<Worker>
    findByStatusInAndLastHeartbeatAtIsNullAndRegisteredAtBeforeOrderByRegisteredAtAscIdAsc(
            Collection<WorkerStatus> statuses,
            Instant threshold,
            Pageable pageable
    );

    @Query("""
            SELECT w
            FROM Worker w
            WHERE w.status IN :statuses
              AND w.activeJobs < w.maxConcurrentJobs
            ORDER BY w.activeJobs ASC, w.id ASC
            """)
    List<Worker> findWorkersWithAvailableCapacity(
            @Param("statuses")
            Collection<WorkerStatus> statuses,
            Pageable pageable
    );

    long countByStatus(WorkerStatus status);

    long countByStatusIn(
            Collection<WorkerStatus> statuses
    );

    @Query("""
            SELECT COALESCE(SUM(w.maxConcurrentJobs), 0)
            FROM Worker w
            WHERE w.status IN :statuses
            """)
    long sumMaximumCapacity(
            @Param("statuses")
            Collection<WorkerStatus> statuses
    );

    @Query("""
            SELECT COALESCE(SUM(w.activeJobs), 0)
            FROM Worker w
            WHERE w.status IN :statuses
            """)
    long sumActiveJobs(
            @Param("statuses")
            Collection<WorkerStatus> statuses
    );
}
