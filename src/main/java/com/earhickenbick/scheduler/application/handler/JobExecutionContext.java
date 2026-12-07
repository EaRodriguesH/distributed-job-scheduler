package com.earhickenbick.scheduler.application.handler;

import java.util.UUID;

public record JobExecutionContext(
        UUID executionId,
        UUID jobId,
        String jobName,
        int attemptNumber,
        String payloadJson,
        Runnable heartbeatCallback
) {
    public void heartbeat() {
        if (heartbeatCallback != null) {
            heartbeatCallback.run();
        }
    }
}
