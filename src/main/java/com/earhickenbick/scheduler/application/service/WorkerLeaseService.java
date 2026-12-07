package com.earhickenbick.scheduler.application.service;

import com.earhickenbick.scheduler.domain.model.DeadLetterJob;
import com.earhickenbick.scheduler.domain.model.ExecutionStatus;
import com.earhickenbick.scheduler.domain.model.JobDefinition;
import com.earhickenbick.scheduler.domain.model.JobExecution;
import com.earhickenbick.scheduler.domain.model.WorkerNode;
import com.earhickenbick.scheduler.domain.model.WorkerStatus;
import com.earhickenbick.scheduler.domain.policy.BackoffPolicy;
import com.earhickenbick.scheduler.infrastructure.config.SchedulerProperties;
import com.earhickenbick.scheduler.infrastructure.metrics.SchedulerMetrics;
import com.earhickenbick.scheduler.infrastructure.persistence.DeadLetterJobRepository;
import com.earhickenbick.scheduler.infrastructure.persistence.JobDefinitionRepository;
import com.earhickenbick.scheduler.infrastructure.persistence.JobExecutionRepository;
import com.earhickenbick.scheduler.infrastructure.persistence.WorkerNodeRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

@Service
public class WorkerLeaseService {

    private final JobExecutionRepository executionRepository;
    private final JobDefinitionRepository jobRepository;
    private final DeadLetterJobRepository dlqRepository;
    private final WorkerNodeRepository workerNodeRepository;
    private final BackoffPolicy backoffPolicy;
    private final SchedulerMetrics metrics;
    private final SchedulerProperties properties;
    private final Clock clock;

    public WorkerLeaseService(
            JobExecutionRepository executionRepository,
            JobDefinitionRepository jobRepository,
            DeadLetterJobRepository dlqRepository,
            WorkerNodeRepository workerNodeRepository,
            BackoffPolicy backoffPolicy,
            SchedulerMetrics metrics,
            SchedulerProperties properties,
            Clock clock
    ) {
        this.executionRepository = executionRepository;
        this.jobRepository = jobRepository;
        this.dlqRepository = dlqRepository;
        this.workerNodeRepository = workerNodeRepository;
        this.backoffPolicy = backoffPolicy;
        this.metrics = metrics;
        this.properties = properties;
        this.clock = clock;
    }

    @Transactional
    public List<ClaimedExecution> claimBatch(String workerId, int batchSize) {
        Instant now = clock.instant();
        List<JobExecution> claimed = executionRepository.claimDueExecutions(now, batchSize);
        if (claimed.isEmpty()) {
            return List.of();
        }

        List<UUID> jobIds = claimed.stream().map(JobExecution::getJobId).distinct().toList();
        Map<UUID, JobDefinition> jobsById = jobRepository.findAllById(jobIds).stream()
                .collect(Collectors.toMap(JobDefinition::getId, Function.identity()));

        for (JobExecution exec : claimed) {
            JobDefinition job = jobsById.get(exec.getJobId());
            int leaseSeconds = job != null ? job.getLeaseDurationSeconds() : properties.getDefaultLeaseSeconds();

            exec.setStatus(ExecutionStatus.LEASED);
            exec.setAttemptCount(exec.getAttemptCount() + 1);
            exec.setLockedBy(workerId);
            exec.setHeartbeatAt(now);
            exec.setLeaseExpiresAt(now.plusSeconds(leaseSeconds));
            exec.setUpdatedAt(now);
        }

        executionRepository.saveAll(claimed);
        metrics.recordClaimed(claimed.size());

        return claimed.stream()
                .map(exec -> new ClaimedExecution(exec, jobsById.get(exec.getJobId())))
                .toList();
    }

    @Transactional
    public boolean markRunning(UUID executionId, String workerId) {
        return executionRepository.findById(executionId)
                .filter(exec -> workerId.equals(exec.getLockedBy()) && exec.getStatus() == ExecutionStatus.LEASED)
                .map(exec -> {
                    Instant now = clock.instant();
                    exec.setStatus(ExecutionStatus.RUNNING);
                    exec.setStartedAt(now);
                    exec.setHeartbeatAt(now);
                    exec.setUpdatedAt(now);
                    executionRepository.save(exec);
                    return true;
                })
                .orElse(false);
    }

    @Transactional
    public boolean renewHeartbeat(UUID executionId, String workerId, int extendSeconds) {
        return executionRepository.findById(executionId)
                .filter(exec -> workerId.equals(exec.getLockedBy())
                        && (exec.getStatus() == ExecutionStatus.LEASED || exec.getStatus() == ExecutionStatus.RUNNING))
                .map(exec -> {
                    Instant now = clock.instant();
                    exec.setHeartbeatAt(now);
                    exec.setLeaseExpiresAt(now.plusSeconds(extendSeconds));
                    exec.setUpdatedAt(now);
                    executionRepository.save(exec);
                    metrics.recordHeartbeat();
                    return true;
                })
                .orElse(false);
    }

    @Transactional
    public void markSucceeded(UUID executionId, String workerId, String resultJson, Duration duration) {
        executionRepository.findById(executionId).ifPresent(exec -> {
            if (!workerId.equals(exec.getLockedBy())) {
                return;
            }
            Instant now = clock.instant();
            exec.setStatus(ExecutionStatus.SUCCEEDED);
            exec.setResultJson(resultJson);
            exec.setLastError(null);
            exec.setFinishedAt(now);
            exec.setLockedBy(null);
            exec.setLeaseExpiresAt(null);
            exec.setUpdatedAt(now);
            executionRepository.save(exec);
            metrics.recordSucceeded(duration);
        });
    }

    @Transactional
    public void handleFailure(UUID executionId, String workerId, String errorMessage) {
        executionRepository.findById(executionId).ifPresent(exec -> {
            if (workerId != null && !workerId.equals(exec.getLockedBy())) {
                return;
            }
            applyFailureTransition(exec, errorMessage);
        });
    }

    @Transactional
    public int reclaimExpiredLeases(int batchSize) {
        Instant now = clock.instant();
        List<JobExecution> expired = executionRepository.findExpiredLeasesForUpdate(now, batchSize);
        for (JobExecution exec : expired) {
            String previousOwner = exec.getLockedBy();
            applyFailureTransition(exec, "Worker lease expired (previous owner: " + previousOwner + ")");
        }
        metrics.recordLeasesReclaimed(expired.size());
        return expired.size();
    }

    @Transactional
    public void recordWorkerHeartbeat(String workerId, String hostname, WorkerStatus status, int activeLeases) {
        Instant now = clock.instant();
        WorkerNode node = workerNodeRepository.findById(workerId)
                .orElseGet(() -> new WorkerNode(workerId, hostname, status, activeLeases, now));
        node.recordHeartbeat(status, activeLeases, now);
        workerNodeRepository.save(node);
    }

    @Transactional(readOnly = true)
    public List<WorkerNode> listWorkers() {
        return workerNodeRepository.findAllByOrderByLastHeartbeatAtDesc();
    }

    private void applyFailureTransition(JobExecution exec, String errorMessage) {
        Instant now = clock.instant();
        JobDefinition job = jobRepository.findById(exec.getJobId()).orElse(null);

        exec.setLastError(truncate(errorMessage, 2000));
        exec.setLockedBy(null);
        exec.setLeaseExpiresAt(null);
        exec.setUpdatedAt(now);

        boolean canRetry = exec.getAttemptCount() <= exec.getMaxRetries();
        if (canRetry) {
            long initialMs = job != null ? job.getInitialBackoffMs() : 1000L;
            double multiplier = job != null ? job.getBackoffMultiplier() : 2.0;
            long maxMs = job != null ? job.getMaxBackoffMs() : 60_000L;

            Duration delay = backoffPolicy.nextDelay(Math.max(1, exec.getAttemptCount()), initialMs, multiplier, maxMs);
            exec.setStatus(ExecutionStatus.RETRY_SCHEDULED);
            exec.setScheduledFor(now.plus(delay));
            executionRepository.save(exec);
            metrics.recordRetried();
        } else {
            exec.setStatus(ExecutionStatus.DEAD_LETTERED);
            exec.setFinishedAt(now);
            executionRepository.save(exec);

            if (dlqRepository.findByExecutionId(exec.getId()).isEmpty()) {
                String jobName = job != null ? job.getName() : "unknown";
                DeadLetterJob dlq = new DeadLetterJob(
                        UUID.randomUUID(),
                        exec.getId(),
                        exec.getJobId(),
                        jobName,
                        exec.getPayloadJson(),
                        exec.getLastError() != null ? exec.getLastError() : "Max retries exceeded",
                        exec.getAttemptCount(),
                        now
                );
                dlqRepository.save(dlq);
            }
            metrics.recordDeadLettered();
        }
    }

    private String truncate(String text, int maxLen) {
        if (text == null) {
            return "Unknown error";
        }
        return text.length() <= maxLen ? text : text.substring(0, maxLen);
    }

    public record ClaimedExecution(JobExecution execution, JobDefinition jobDefinition) {}
}
