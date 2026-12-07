package com.earhickenbick.scheduler.domain.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "job_executions")
public class JobExecution {

    @Id
    private UUID id;

    @Column(name = "job_id", nullable = false)
    private UUID jobId;

    @Column(name = "idempotency_key", length = 200)
    private String idempotencyKey;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 30)
    private ExecutionStatus status;

    @Column(name = "attempt_count", nullable = false)
    private int attemptCount;

    @Column(name = "max_retries", nullable = false)
    private int maxRetries;

    @Column(name = "payload_json", nullable = false, columnDefinition = "TEXT")
    private String payloadJson = "{}";

    @Column(name = "scheduled_for", nullable = false)
    private Instant scheduledFor;

    @Column(name = "locked_by", length = 120)
    private String lockedBy;

    @Column(name = "lease_token")
    private UUID leaseToken;

    @Column(name = "lease_expires_at")
    private Instant leaseExpiresAt;

    @Column(name = "heartbeat_at")
    private Instant heartbeatAt;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "finished_at")
    private Instant finishedAt;

    @Column(name = "last_error", columnDefinition = "TEXT")
    private String lastError;

    @Column(name = "result_json", columnDefinition = "TEXT")
    private String resultJson;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected JobExecution() {
    }

    public JobExecution(
            UUID id,
            UUID jobId,
            String idempotencyKey,
            int maxRetries,
            String payloadJson,
            Instant scheduledFor,
            Instant now
    ) {
        this.id = id;
        this.jobId = jobId;
        this.idempotencyKey = idempotencyKey;
        this.status = ExecutionStatus.PENDING;
        this.attemptCount = 0;
        this.maxRetries = maxRetries;
        this.payloadJson = payloadJson != null ? payloadJson : "{}";
        this.scheduledFor = scheduledFor;
        this.createdAt = now;
        this.updatedAt = now;
    }

    public UUID getId() { return id; }
    public UUID getJobId() { return jobId; }
    public String getIdempotencyKey() { return idempotencyKey; }
    public ExecutionStatus getStatus() { return status; }
    public int getAttemptCount() { return attemptCount; }
    public int getMaxRetries() { return maxRetries; }
    public String getPayloadJson() { return payloadJson; }
    public Instant getScheduledFor() { return scheduledFor; }
    public String getLockedBy() { return lockedBy; }
    public UUID getLeaseToken() { return leaseToken; }
    public Instant getLeaseExpiresAt() { return leaseExpiresAt; }
    public Instant getHeartbeatAt() { return heartbeatAt; }
    public Instant getStartedAt() { return startedAt; }
    public Instant getFinishedAt() { return finishedAt; }
    public String getLastError() { return lastError; }
    public String getResultJson() { return resultJson; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }

    public void setStatus(ExecutionStatus status) { this.status = status; }
    public void setAttemptCount(int attemptCount) { this.attemptCount = attemptCount; }
    public void setScheduledFor(Instant scheduledFor) { this.scheduledFor = scheduledFor; }
    public void setLockedBy(String lockedBy) { this.lockedBy = lockedBy; }
    public void setLeaseToken(UUID leaseToken) { this.leaseToken = leaseToken; }
    public void setLeaseExpiresAt(Instant leaseExpiresAt) { this.leaseExpiresAt = leaseExpiresAt; }
    public void setHeartbeatAt(Instant heartbeatAt) { this.heartbeatAt = heartbeatAt; }
    public void setStartedAt(Instant startedAt) { this.startedAt = startedAt; }
    public void setFinishedAt(Instant finishedAt) { this.finishedAt = finishedAt; }
    public void setLastError(String lastError) { this.lastError = lastError; }
    public void setResultJson(String resultJson) { this.resultJson = resultJson; }
    public void setUpdatedAt(Instant updatedAt) { this.updatedAt = updatedAt; }
}
