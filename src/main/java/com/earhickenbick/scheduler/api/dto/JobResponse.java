package com.earhickenbick.scheduler.api.dto;

import com.earhickenbick.scheduler.domain.model.JobDefinition;
import com.earhickenbick.scheduler.domain.model.JobStatus;

import java.time.Instant;
import java.util.UUID;

public record JobResponse(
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
        Instant createdAt,
        Instant updatedAt
) {
    public static JobResponse from(JobDefinition job) {
        return new JobResponse(
                job.getId(),
                job.getName(),
                job.getDescription(),
                job.getHandlerType(),
                job.getPayloadJson(),
                job.getCronExpression(),
                job.getTimezone(),
                job.getMaxRetries(),
                job.getInitialBackoffMs(),
                job.getBackoffMultiplier(),
                job.getMaxBackoffMs(),
                job.getLeaseDurationSeconds(),
                job.getStatus(),
                job.getNextRunAt(),
                job.getCreatedAt(),
                job.getUpdatedAt()
        );
    }
}
