package com.earhickenbick.scheduler.api.dto;

import com.earhickenbick.scheduler.domain.model.ExecutionStatus;
import com.earhickenbick.scheduler.domain.model.JobExecution;

import java.time.Instant;
import java.util.UUID;

public record ExecutionResponse(
        UUID id,
        UUID jobId,
        String idempotencyKey,
        ExecutionStatus status,
        int attemptCount,
        int maxRetries,
        String payloadJson,
        Instant scheduledFor,
        String lockedBy,
        Instant leaseExpiresAt,
        Instant heartbeatAt,
        Instant startedAt,
        Instant finishedAt,
        String lastError,
        String resultJson,
        Instant createdAt
) {
    public static ExecutionResponse from(JobExecution exec) {
        return new ExecutionResponse(
                exec.getId(),
                exec.getJobId(),
                exec.getIdempotencyKey(),
                exec.getStatus(),
                exec.getAttemptCount(),
                exec.getMaxRetries(),
                exec.getPayloadJson(),
                exec.getScheduledFor(),
                exec.getLockedBy(),
                exec.getLeaseExpiresAt(),
                exec.getHeartbeatAt(),
                exec.getStartedAt(),
                exec.getFinishedAt(),
                exec.getLastError(),
                exec.getResultJson(),
                exec.getCreatedAt()
        );
    }
}
