package com.earhickenbick.scheduler.domain.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "dead_letter_jobs")
public class DeadLetterJob {

    @Id
    private UUID id;

    @Column(name = "execution_id", nullable = false, unique = true)
    private UUID executionId;

    @Column(name = "job_id", nullable = false)
    private UUID jobId;

    @Column(name = "job_name", nullable = false, length = 120)
    private String jobName;

    @Column(name = "payload_json", nullable = false, columnDefinition = "TEXT")
    private String payloadJson = "{}";

    @Column(name = "failure_reason", nullable = false, columnDefinition = "TEXT")
    private String failureReason;

    @Column(name = "attempt_count", nullable = false)
    private int attemptCount;

    @Column(name = "failed_at", nullable = false)
    private Instant failedAt;

    @Column(name = "requeued_at")
    private Instant requeuedAt;

    @Column(name = "requeued_execution_id")
    private UUID requeuedExecutionId;

    protected DeadLetterJob() {
    }

    public DeadLetterJob(
            UUID id,
            UUID executionId,
            UUID jobId,
            String jobName,
            String payloadJson,
            String failureReason,
            int attemptCount,
            Instant failedAt
    ) {
        this.id = id;
        this.executionId = executionId;
        this.jobId = jobId;
        this.jobName = jobName;
        this.payloadJson = payloadJson != null ? payloadJson : "{}";
        this.failureReason = failureReason;
        this.attemptCount = attemptCount;
        this.failedAt = failedAt;
    }

    public UUID getId() { return id; }
    public UUID getExecutionId() { return executionId; }
    public UUID getJobId() { return jobId; }
    public String getJobName() { return jobName; }
    public String getPayloadJson() { return payloadJson; }
    public String getFailureReason() { return failureReason; }
    public int getAttemptCount() { return attemptCount; }
    public Instant getFailedAt() { return failedAt; }
    public Instant getRequeuedAt() { return requeuedAt; }
    public UUID getRequeuedExecutionId() { return requeuedExecutionId; }

    public void markRequeued(UUID newExecutionId, Instant now) {
        this.requeuedExecutionId = newExecutionId;
        this.requeuedAt = now;
    }
}
