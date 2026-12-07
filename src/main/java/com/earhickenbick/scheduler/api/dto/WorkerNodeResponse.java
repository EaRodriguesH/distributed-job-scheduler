package com.earhickenbick.scheduler.api.dto;

import com.earhickenbick.scheduler.domain.model.WorkerNode;
import com.earhickenbick.scheduler.domain.model.WorkerStatus;

import java.time.Instant;

public record WorkerNodeResponse(
        String workerId,
        String hostname,
        WorkerStatus status,
        int activeLeases,
        Instant lastHeartbeatAt,
        Instant startedAt
) {
    public static WorkerNodeResponse from(WorkerNode node) {
        return new WorkerNodeResponse(
                node.getWorkerId(),
                node.getHostname(),
                node.getStatus(),
                node.getActiveLeases(),
                node.getLastHeartbeatAt(),
                node.getStartedAt()
        );
    }
}
