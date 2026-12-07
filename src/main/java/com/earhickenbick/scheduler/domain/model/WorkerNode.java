package com.earhickenbick.scheduler.domain.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

@Entity
@Table(name = "worker_nodes")
public class WorkerNode {

    @Id
    @Column(name = "worker_id", length = 120)
    private String workerId;

    @Column(nullable = false, length = 200)
    private String hostname;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private WorkerStatus status;

    @Column(name = "active_leases", nullable = false)
    private int activeLeases;

    @Column(name = "last_heartbeat_at", nullable = false)
    private Instant lastHeartbeatAt;

    @Column(name = "started_at", nullable = false)
    private Instant startedAt;

    protected WorkerNode() {
    }

    public WorkerNode(String workerId, String hostname, WorkerStatus status, int activeLeases, Instant now) {
        this.workerId = workerId;
        this.hostname = hostname;
        this.status = status;
        this.activeLeases = activeLeases;
        this.lastHeartbeatAt = now;
        this.startedAt = now;
    }

    public String getWorkerId() { return workerId; }
    public String getHostname() { return hostname; }
    public WorkerStatus getStatus() { return status; }
    public int getActiveLeases() { return activeLeases; }
    public Instant getLastHeartbeatAt() { return lastHeartbeatAt; }
    public Instant getStartedAt() { return startedAt; }

    public void recordHeartbeat(WorkerStatus status, int activeLeases, Instant now) {
        this.status = status;
        this.activeLeases = activeLeases;
        this.lastHeartbeatAt = now;
    }
}
