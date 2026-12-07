package com.earhickenbick.scheduler.api.dto;

import com.earhickenbick.scheduler.domain.model.DeadLetterJob;

import java.time.Instant;
import java.util.UUID;

public record DeadLetterResponse(
        UUID id,
        UUID executionId,
        UUID jobId,
        String jobName,
        String payloadJson,
        String failureReason,
        int attemptCount,
        Instant failedAt,
        Instant requeuedAt,
        UUID requeuedExecutionId
) {
    public static DeadLetterResponse from(DeadLetterJob dlq) {
        return new DeadLetterResponse(
                dlq.getId(),
                dlq.getExecutionId(),
                dlq.getJobId(),
                dlq.getJobName(),
                dlq.getPayloadJson(),
                dlq.getFailureReason(),
                dlq.getAttemptCount(),
                dlq.getFailedAt(),
                dlq.getRequeuedAt(),
                dlq.getRequeuedExecutionId()
        );
    }
}
