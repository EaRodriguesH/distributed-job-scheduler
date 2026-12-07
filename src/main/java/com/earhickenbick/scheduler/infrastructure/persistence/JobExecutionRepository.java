package com.earhickenbick.scheduler.infrastructure.persistence;

import com.earhickenbick.scheduler.domain.model.ExecutionStatus;
import com.earhickenbick.scheduler.domain.model.JobExecution;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface JobExecutionRepository extends JpaRepository<JobExecution, UUID> {

    Optional<JobExecution> findByJobIdAndIdempotencyKey(UUID jobId, String idempotencyKey);

    Page<JobExecution> findByJobIdOrderByCreatedAtDesc(UUID jobId, Pageable pageable);

    Page<JobExecution> findByStatusOrderByCreatedAtDesc(ExecutionStatus status, Pageable pageable);

    long countByStatus(ExecutionStatus status);

    @Modifying
    @Query(value = """
            INSERT INTO job_executions (
                id, job_id, idempotency_key, status, attempt_count, max_retries,
                payload_json, scheduled_for, created_at, updated_at
            ) VALUES (
                :id, :jobId, :idempotencyKey, 'PENDING', 0, :maxRetries,
                :payloadJson, :scheduledFor, :now, :now
            )
            ON CONFLICT (job_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
            """, nativeQuery = true)
    int insertIdempotent(
            @Param("id") UUID id,
            @Param("jobId") UUID jobId,
            @Param("idempotencyKey") String idempotencyKey,
            @Param("maxRetries") int maxRetries,
            @Param("payloadJson") String payloadJson,
            @Param("scheduledFor") Instant scheduledFor,
            @Param("now") Instant now
    );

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

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE job_executions
            SET status = 'RUNNING',
                started_at = :now,
                heartbeat_at = :now,
                updated_at = :now
            WHERE id = :id
              AND status = 'LEASED'
              AND locked_by = :workerId
              AND lease_token = :leaseToken
              AND attempt_count = :attemptCount
            """, nativeQuery = true)
    int transitionToRunning(
            @Param("id") UUID id,
            @Param("workerId") String workerId,
            @Param("leaseToken") UUID leaseToken,
            @Param("attemptCount") int attemptCount,
            @Param("now") Instant now
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE job_executions
            SET heartbeat_at = :now,
                lease_expires_at = :newExpiresAt,
                updated_at = :now
            WHERE id = :id
              AND status IN ('LEASED', 'RUNNING')
              AND locked_by = :workerId
              AND lease_token = :leaseToken
              AND attempt_count = :attemptCount
            """, nativeQuery = true)
    int renewLease(
            @Param("id") UUID id,
            @Param("workerId") String workerId,
            @Param("leaseToken") UUID leaseToken,
            @Param("attemptCount") int attemptCount,
            @Param("now") Instant now,
            @Param("newExpiresAt") Instant newExpiresAt
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE job_executions
            SET status = 'SUCCEEDED',
                result_json = :resultJson,
                last_error = NULL,
                finished_at = :now,
                locked_by = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                updated_at = :now
            WHERE id = :id
              AND status IN ('LEASED', 'RUNNING')
              AND locked_by = :workerId
              AND lease_token = :leaseToken
              AND attempt_count = :attemptCount
            """, nativeQuery = true)
    int transitionToSucceeded(
            @Param("id") UUID id,
            @Param("workerId") String workerId,
            @Param("leaseToken") UUID leaseToken,
            @Param("attemptCount") int attemptCount,
            @Param("resultJson") String resultJson,
            @Param("now") Instant now
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE job_executions
            SET status = 'RETRY_SCHEDULED',
                last_error = :errorMessage,
                scheduled_for = :scheduledFor,
                locked_by = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                updated_at = :now
            WHERE id = :id
              AND status IN ('LEASED', 'RUNNING')
              AND locked_by = :workerId
              AND lease_token = :leaseToken
              AND attempt_count = :attemptCount
            """, nativeQuery = true)
    int transitionToRetry(
            @Param("id") UUID id,
            @Param("workerId") String workerId,
            @Param("leaseToken") UUID leaseToken,
            @Param("attemptCount") int attemptCount,
            @Param("errorMessage") String errorMessage,
            @Param("scheduledFor") Instant scheduledFor,
            @Param("now") Instant now
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE job_executions
            SET status = 'DEAD_LETTERED',
                last_error = :errorMessage,
                finished_at = :now,
                locked_by = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                updated_at = :now
            WHERE id = :id
              AND status IN ('LEASED', 'RUNNING')
              AND locked_by = :workerId
              AND lease_token = :leaseToken
              AND attempt_count = :attemptCount
            """, nativeQuery = true)
    int transitionToDeadLetter(
            @Param("id") UUID id,
            @Param("workerId") String workerId,
            @Param("leaseToken") UUID leaseToken,
            @Param("attemptCount") int attemptCount,
            @Param("errorMessage") String errorMessage,
            @Param("now") Instant now
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE job_executions
            SET status = 'CANCELLED',
                finished_at = :now,
                locked_by = NULL,
                lease_token = NULL,
                lease_expires_at = NULL,
                updated_at = :now
            WHERE id = :id
              AND status IN ('PENDING', 'RETRY_SCHEDULED', 'LEASED', 'RUNNING')
            """, nativeQuery = true)
    int cancelIfActive(@Param("id") UUID id, @Param("now") Instant now);
}
