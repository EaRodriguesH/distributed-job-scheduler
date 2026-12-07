package com.earhickenbick.scheduler.api.dto;

import java.time.Instant;

public record TriggerJobRequest(
        String idempotencyKey,
        String payloadJson,
        Instant scheduledFor
) {}
