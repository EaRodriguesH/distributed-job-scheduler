package com.earhickenbick.scheduler.infrastructure.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Configuration
@ConfigurationProperties(prefix = "scheduler.worker")
public class SchedulerProperties {

    private boolean enabled = true;
    private String id = "worker-local-1";
    private int batchSize = 10;
    private long pollIntervalMs = 1000L;
    private long heartbeatIntervalMs = 5000L;
    private long leaseReclaimIntervalMs = 10_000L;
    private long plannerIntervalMs = 5000L;
    private int concurrency = 4;
    private int defaultLeaseSeconds = 30;

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    public int getBatchSize() { return batchSize; }
    public void setBatchSize(int batchSize) { this.batchSize = batchSize; }
    public long getPollIntervalMs() { return pollIntervalMs; }
    public void setPollIntervalMs(long pollIntervalMs) { this.pollIntervalMs = pollIntervalMs; }
    public long getHeartbeatIntervalMs() { return heartbeatIntervalMs; }
    public void setHeartbeatIntervalMs(long heartbeatIntervalMs) { this.heartbeatIntervalMs = heartbeatIntervalMs; }
    public long getLeaseReclaimIntervalMs() { return leaseReclaimIntervalMs; }
    public void setLeaseReclaimIntervalMs(long leaseReclaimIntervalMs) { this.leaseReclaimIntervalMs = leaseReclaimIntervalMs; }
    public long getPlannerIntervalMs() { return plannerIntervalMs; }
    public void setPlannerIntervalMs(long plannerIntervalMs) { this.plannerIntervalMs = plannerIntervalMs; }
    public int getConcurrency() { return concurrency; }
    public void setConcurrency(int concurrency) { this.concurrency = concurrency; }
    public int getDefaultLeaseSeconds() { return defaultLeaseSeconds; }
    public void setDefaultLeaseSeconds(int defaultLeaseSeconds) { this.defaultLeaseSeconds = defaultLeaseSeconds; }
}
