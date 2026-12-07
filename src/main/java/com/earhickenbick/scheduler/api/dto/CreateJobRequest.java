package com.earhickenbick.scheduler.api.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record CreateJobRequest(
        @NotBlank @Size(max = 120) String name,
        @Size(max = 500) String description,
        @NotBlank @Size(max = 60) String handlerType,
        String payloadJson,
        @Size(max = 100) String cronExpression,
        @Size(max = 64) String timezone,
        @Min(0) @Max(50) Integer maxRetries,
        @Min(10) Long initialBackoffMs,
        Double backoffMultiplier,
        @Min(10) Long maxBackoffMs,
        @Min(2) @Max(3600) Integer leaseDurationSeconds
) {}
