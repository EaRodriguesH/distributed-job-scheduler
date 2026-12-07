package com.earhickenbick.scheduler.infrastructure.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class SchedulerMetrics {

    private final Counter claimedCounter;
    private final Counter succeededCounter;
    private final Counter retriedCounter;
    private final Counter deadLetteredCounter;
    private final Counter leasesReclaimedCounter;
    private final Counter heartbeatsCounter;
    private final Timer executionTimer;

    public SchedulerMetrics(MeterRegistry registry) {
        this.claimedCounter = Counter.builder("scheduler.jobs.claimed.total")
                .description("Total job executions claimed by workers")
                .register(registry);
        this.succeededCounter = Counter.builder("scheduler.jobs.succeeded.total")
                .description("Total job executions completed successfully")
                .register(registry);
        this.retriedCounter = Counter.builder("scheduler.jobs.retried.total")
                .description("Total job executions scheduled for retry")
                .register(registry);
        this.deadLetteredCounter = Counter.builder("scheduler.jobs.dead_lettered.total")
                .description("Total job executions moved to dead-letter queue")
                .register(registry);
        this.leasesReclaimedCounter = Counter.builder("scheduler.leases.reclaimed.total")
                .description("Total expired worker leases reclaimed")
                .register(registry);
        this.heartbeatsCounter = Counter.builder("scheduler.heartbeats.total")
                .description("Total lease heartbeats renewed")
                .register(registry);
        this.executionTimer = Timer.builder("scheduler.execution.duration")
                .description("Execution duration of handled jobs")
                .register(registry);
    }

    public void recordClaimed(int count) {
        if (count > 0) {
            claimedCounter.increment(count);
        }
    }

    public void recordSucceeded(Duration duration) {
        succeededCounter.increment();
        executionTimer.record(duration);
    }

    public void recordRetried() {
        retriedCounter.increment();
    }

    public void recordDeadLettered() {
        deadLetteredCounter.increment();
    }

    public void recordLeasesReclaimed(int count) {
        if (count > 0) {
            leasesReclaimedCounter.increment(count);
        }
    }

    public void recordHeartbeat() {
        heartbeatsCounter.increment();
    }
}
