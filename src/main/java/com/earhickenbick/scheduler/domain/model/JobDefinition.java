package com.earhickenbick.scheduler.domain.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "job_definitions")
public class JobDefinition {

    @Id
    private UUID id;

    @Column(nullable = false, unique = true, length = 120)
    private String name;

    @Column(length = 500)
    private String description;

    @Column(name = "handler_type", nullable = false, length = 60)
    private String handlerType;

    @Column(name = "payload_json", nullable = false, columnDefinition = "TEXT")
    private String payloadJson = "{}";

    @Column(name = "cron_expression", length = 100)
    private String cronExpression;

    @Column(nullable = false, length = 64)
    private String timezone = "UTC";

    @Column(name = "max_retries", nullable = false)
    private int maxRetries = 3;

    @Column(name = "initial_backoff_ms", nullable = false)
    private long initialBackoffMs = 1000L;

    @Column(name = "backoff_multiplier", nullable = false)
    private double backoffMultiplier = 2.0;

    @Column(name = "max_backoff_ms", nullable = false)
    private long maxBackoffMs = 60_000L;

    @Column(name = "lease_duration_seconds", nullable = false)
    private int leaseDurationSeconds = 30;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private JobStatus status = JobStatus.ACTIVE;

    @Column(name = "next_run_at")
    private Instant nextRunAt;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @Version
    private Long version;

    protected JobDefinition() {
    }

    public JobDefinition(
            UUID id,
            String name,
            String description,
            String handlerType,
            String payloadJson,
            String cronExpression,
            String timezone,
            int maxRetries,
            long initialBackoffMs,
            double backoffMultiplier,
            long maxBackoffMs,
            int leaseDurationSeconds,
            JobStatus status,
            Instant nextRunAt,
            Instant now
    ) {
        this.id = id;
        this.name = name;
        this.description = description;
        this.handlerType = handlerType;
        this.payloadJson = payloadJson != null ? payloadJson : "{}";
        this.cronExpression = cronExpression;
        this.timezone = timezone != null ? timezone : "UTC";
        this.maxRetries = maxRetries;
        this.initialBackoffMs = initialBackoffMs;
        this.backoffMultiplier = backoffMultiplier;
        this.maxBackoffMs = maxBackoffMs;
        this.leaseDurationSeconds = leaseDurationSeconds;
        this.status = status != null ? status : JobStatus.ACTIVE;
        this.nextRunAt = nextRunAt;
        this.createdAt = now;
        this.updatedAt = now;
    }

    public UUID getId() { return id; }
    public String getName() { return name; }
    public String getDescription() { return description; }
    public String getHandlerType() { return handlerType; }
    public String getPayloadJson() { return payloadJson; }
    public String getCronExpression() { return cronExpression; }
    public String getTimezone() { return timezone; }
    public int getMaxRetries() { return maxRetries; }
    public long getInitialBackoffMs() { return initialBackoffMs; }
    public double getBackoffMultiplier() { return backoffMultiplier; }
    public long getMaxBackoffMs() { return maxBackoffMs; }
    public int getLeaseDurationSeconds() { return leaseDurationSeconds; }
    public JobStatus getStatus() { return status; }
    public Instant getNextRunAt() { return nextRunAt; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
    public Long getVersion() { return version; }

    public void setDescription(String description) { this.description = description; }
    public void setPayloadJson(String payloadJson) { this.payloadJson = payloadJson; }
    public void setCronExpression(String cronExpression) { this.cronExpression = cronExpression; }
    public void setTimezone(String timezone) { this.timezone = timezone; }
    public void setMaxRetries(int maxRetries) { this.maxRetries = maxRetries; }
    public void setInitialBackoffMs(long initialBackoffMs) { this.initialBackoffMs = initialBackoffMs; }
    public void setBackoffMultiplier(double backoffMultiplier) { this.backoffMultiplier = backoffMultiplier; }
    public void setMaxBackoffMs(long maxBackoffMs) { this.maxBackoffMs = maxBackoffMs; }
    public void setLeaseDurationSeconds(int leaseDurationSeconds) { this.leaseDurationSeconds = leaseDurationSeconds; }
    public void setStatus(JobStatus status) { this.status = status; }
    public void setNextRunAt(Instant nextRunAt) { this.nextRunAt = nextRunAt; }
    public void setUpdatedAt(Instant updatedAt) { this.updatedAt = updatedAt; }
}
