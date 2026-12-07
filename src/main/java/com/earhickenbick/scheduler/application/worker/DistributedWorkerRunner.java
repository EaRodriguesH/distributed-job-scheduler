package com.earhickenbick.scheduler.application.worker;

import com.earhickenbick.scheduler.application.handler.JobExecutionContext;
import com.earhickenbick.scheduler.application.handler.JobHandler;
import com.earhickenbick.scheduler.application.handler.JobHandlerRegistry;
import com.earhickenbick.scheduler.application.service.JobPlannerService;
import com.earhickenbick.scheduler.application.service.WorkerLeaseService;
import com.earhickenbick.scheduler.domain.model.JobDefinition;
import com.earhickenbick.scheduler.domain.model.JobExecution;
import com.earhickenbick.scheduler.domain.model.WorkerStatus;
import com.earhickenbick.scheduler.infrastructure.config.SchedulerProperties;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class DistributedWorkerRunner {

    private static final Logger log = LoggerFactory.getLogger(DistributedWorkerRunner.class);

    private final WorkerLeaseService leaseService;
    private final JobPlannerService plannerService;
    private final JobHandlerRegistry handlerRegistry;
    private final SchedulerProperties properties;
    private final ExecutorService executor;
    private final ScheduledExecutorService heartbeatScheduler;
    private final AtomicInteger activeLeases = new AtomicInteger(0);
    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);
    private final String hostname;

    public DistributedWorkerRunner(
            WorkerLeaseService leaseService,
            JobPlannerService plannerService,
            JobHandlerRegistry handlerRegistry,
            SchedulerProperties properties
    ) {
        this.leaseService = leaseService;
        this.plannerService = plannerService;
        this.handlerRegistry = handlerRegistry;
        this.properties = properties;
        this.executor = Executors.newFixedThreadPool(Math.max(1, properties.getConcurrency()));
        this.heartbeatScheduler = Executors.newScheduledThreadPool(2);
        this.hostname = resolveHostname();
    }

    @Scheduled(fixedDelayString = "${scheduler.worker.planner-interval-ms:5000}")
    public void runPlanner() {
        if (!properties.isEnabled() || shuttingDown.get()) {
            return;
        }
        try {
            int planned = plannerService.planDueCronJobs(properties.getBatchSize());
            if (planned > 0) {
                log.debug("Planner enqueued {} cron executions", planned);
            }
        } catch (Exception ex) {
            log.warn("Cron planner cycle failed: {}", ex.getMessage());
        }
    }

    @Scheduled(fixedDelayString = "${scheduler.worker.poll-interval-ms:1000}")
    public void pollAndDispatch() {
        if (!properties.isEnabled() || shuttingDown.get()) {
            return;
        }
        int capacity = Math.max(0, properties.getConcurrency() - activeLeases.get());
        if (capacity == 0) {
            return;
        }
        int batch = Math.min(properties.getBatchSize(), capacity);
        List<WorkerLeaseService.ClaimedExecution> claimed = leaseService.claimBatch(properties.getId(), batch);
        for (WorkerLeaseService.ClaimedExecution item : claimed) {
            activeLeases.incrementAndGet();
            executor.submit(() -> executeClaimed(item));
        }
    }

    @Scheduled(fixedDelayString = "${scheduler.worker.lease-reclaim-interval-ms:10000}")
    public void reclaimExpiredLeases() {
        if (!properties.isEnabled() || shuttingDown.get()) {
            return;
        }
        try {
            int reclaimed = leaseService.reclaimExpiredLeases(properties.getBatchSize());
            if (reclaimed > 0) {
                log.info("Reclaimed {} expired worker leases", reclaimed);
            }
        } catch (Exception ex) {
            log.warn("Lease reclaim cycle failed: {}", ex.getMessage());
        }
    }

    @Scheduled(fixedDelayString = "${scheduler.worker.heartbeat-interval-ms:5000}")
    public void sendNodeHeartbeat() {
        if (!properties.isEnabled()) {
            return;
        }
        try {
            WorkerStatus status = shuttingDown.get() ? WorkerStatus.DRAINING : WorkerStatus.UP;
            leaseService.recordWorkerHeartbeat(properties.getId(), hostname, status, activeLeases.get());
        } catch (Exception ex) {
            log.warn("Worker node heartbeat failed: {}", ex.getMessage());
        }
    }

    public void executeClaimed(WorkerLeaseService.ClaimedExecution claimed) {
        JobExecution exec = claimed.execution();
        JobDefinition job = claimed.jobDefinition();
        String workerId = exec.getLockedBy() != null ? exec.getLockedBy() : properties.getId();
        UUID leaseToken = exec.getLeaseToken();
        int attempt = exec.getAttemptCount();
        Instant started = Instant.now();

        AtomicBoolean leaseLost = new AtomicBoolean(false);
        Thread executionThread = Thread.currentThread();
        ScheduledFuture<?> autoHeartbeat = null;

        try {
            if (job == null) {
                leaseService.handleFailure(exec.getId(), workerId, leaseToken, attempt, "Job definition not found");
                return;
            }
            if (!leaseService.markRunning(exec.getId(), workerId, leaseToken, attempt)) {
                return;
            }

            int leaseSeconds = job.getLeaseDurationSeconds();
            long renewEveryMs = Math.max(500L, (leaseSeconds * 1000L) / 3L);
            autoHeartbeat = heartbeatScheduler.scheduleAtFixedRate(() -> {
                try {
                    boolean renewed = leaseService.renewHeartbeat(exec.getId(), workerId, leaseToken, attempt, leaseSeconds);
                    if (!renewed) {
                        leaseLost.set(true);
                        executionThread.interrupt();
                    }
                } catch (Exception ex) {
                    log.warn("Auto-heartbeat failed for execution {}: {}", exec.getId(), ex.getMessage());
                }
            }, renewEveryMs, renewEveryMs, TimeUnit.MILLISECONDS);

            JobHandler handler = handlerRegistry.getRequired(job.getHandlerType());
            JobExecutionContext ctx = new JobExecutionContext(
                    exec.getId(),
                    job.getId(),
                    job.getName(),
                    attempt,
                    exec.getPayloadJson(),
                    () -> {
                        boolean renewed = leaseService.renewHeartbeat(exec.getId(), workerId, leaseToken, attempt, leaseSeconds);
                        if (!renewed) {
                            leaseLost.set(true);
                            executionThread.interrupt();
                        }
                    },
                    leaseLost::get
            );

            String result = handler.execute(ctx);
            if (!leaseLost.get()) {
                leaseService.markSucceeded(exec.getId(), workerId, leaseToken, attempt, result, Duration.between(started, Instant.now()));
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            if (!leaseLost.get()) {
                leaseService.handleFailure(exec.getId(), workerId, leaseToken, attempt, "Execution interrupted");
            }
        } catch (Exception ex) {
            if (!leaseLost.get()) {
                log.warn("Execution {} failed on attempt {}: {}", exec.getId(), attempt, ex.getMessage());
                leaseService.handleFailure(exec.getId(), workerId, leaseToken, attempt, ex.getMessage());
            }
        } finally {
            if (autoHeartbeat != null) {
                autoHeartbeat.cancel(false);
            }
            Thread.interrupted(); // clear interrupt flag on worker thread
            activeLeases.decrementAndGet();
        }
    }

    @PreDestroy
    public void shutdown() {
        shuttingDown.set(true);
        heartbeatScheduler.shutdownNow();
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
    }

    private String resolveHostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception ex) {
            return "unknown-host";
        }
    }
}
