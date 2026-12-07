package com.earhickenbick.scheduler.application.handler;

import java.util.UUID;
import java.util.function.BooleanSupplier;

public record JobExecutionContext(
        UUID executionId,
        UUID jobId,
        String jobName,
        int attemptNumber,
        String payloadJson,
        Runnable heartbeatCallback,
        BooleanSupplier leaseLostSupplier
) {
    public JobExecutionContext(
            UUID executionId,
            UUID jobId,
            String jobName,
            int attemptNumber,
            String payloadJson,
            Runnable heartbeatCallback
    ) {
        this(executionId, jobId, jobName, attemptNumber, payloadJson, heartbeatCallback, () -> false);
    }

    public void heartbeat() {
        if (heartbeatCallback != null) {
            heartbeatCallback.run();
        }
    }

    public boolean isLeaseLost() {
        return leaseLostSupplier != null && leaseLostSupplier.getAsBoolean();
    }
}
