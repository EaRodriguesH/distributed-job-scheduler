package com.earhickenbick.scheduler.infrastructure.persistence;

import com.earhickenbick.scheduler.domain.model.ExecutionStatus;
import com.earhickenbick.scheduler.domain.model.JobExecution;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface JobExecutionRepository extends JpaRepository<JobExecution, UUID> {

    Optional<JobExecution> findByIdempotencyKey(String idempotencyKey);

    Page<JobExecution> findByJobIdOrderByCreatedAtDesc(UUID jobId, Pageable pageable);

    Page<JobExecution> findByStatusOrderByCreatedAtDesc(ExecutionStatus status, Pageable pageable);

    long countByStatus(ExecutionStatus status);

    @Query(value = """
            SELECT * FROM job_executions
            WHERE status IN ('PENDING', 'RETRY_SCHEDULED')
              AND scheduled_for <= :now
            ORDER BY scheduled_for ASC, created_at ASC
            FOR UPDATE SKIP LOCKED
            LIMIT :batchSize
            """, nativeQuery = true)
    List<JobExecution> claimDueExecutions(@Param("now") Instant now, @Param("batchSize") int batchSize);

    @Query(value = """
            SELECT * FROM job_executions
            WHERE status IN ('LEASED', 'RUNNING')
              AND lease_expires_at IS NOT NULL
              AND lease_expires_at < :now
            ORDER BY lease_expires_at ASC
            FOR UPDATE SKIP LOCKED
            LIMIT :batchSize
            """, nativeQuery = true)
    List<JobExecution> findExpiredLeasesForUpdate(@Param("now") Instant now, @Param("batchSize") int batchSize);
}
