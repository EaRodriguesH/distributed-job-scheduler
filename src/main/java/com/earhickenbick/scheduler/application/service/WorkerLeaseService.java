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
            exec.setLeaseToken(UUID.randomUUID());
            exec.setHeartbeatAt(now);
            exec.setLeaseExpiresAt(now.plusSeconds(leaseSeconds));
            exec.setUpdatedAt(now);
        }

        executionRepository.saveAllAndFlush(claimed);
        metrics.recordClaimed(claimed.size());

        return claimed.stream()
                .map(exec -> new ClaimedExecution(exec, jobsById.get(exec.getJobId())))
                .toList();
    }

    @Transactional
    public boolean markRunning(UUID executionId, String workerId, UUID leaseToken, int attemptCount) {
        if (leaseToken == null) {
            return false;
        }
        return executionRepository.transitionToRunning(
                executionId, workerId, leaseToken, attemptCount, clock.instant()) == 1;
    }

    @Transactional
    public boolean renewHeartbeat(UUID executionId, String workerId, UUID leaseToken, int attemptCount, int extendSeconds) {
        if (leaseToken == null) {
            return false;
        }
        Instant now = clock.instant();
        int updated = executionRepository.renewLease(
                executionId, workerId, leaseToken, attemptCount, now, now.plusSeconds(extendSeconds));
        if (updated == 1) {
            metrics.recordHeartbeat();
            return true;
        }
        return false;
    }

    @Transactional
    public boolean markSucceeded(UUID executionId, String workerId, UUID leaseToken, int attemptCount, String resultJson, Duration duration) {
        if (leaseToken == null) {
            return false;
        }
        int updated = executionRepository.transitionToSucceeded(
                executionId, workerId, leaseToken, attemptCount, resultJson, clock.instant());
        if (updated == 1) {
            metrics.recordSucceeded(duration);
            return true;
        }
        return false;
    }

    @Transactional
    public boolean handleFailure(UUID executionId, String workerId, UUID leaseToken, int attemptCount, String errorMessage) {
        if (leaseToken == null) {
            return false;
        }
        JobExecution exec = executionRepository.findById(executionId).orElse(null);
        if (exec == null) {
            return false;
        }
        return applyFencedFailureTransition(exec, workerId, leaseToken, attemptCount, errorMessage);
    }

    @Transactional
    public int reclaimExpiredLeases(int batchSize) {
        Instant now = clock.instant();
        List<JobExecution> expired = executionRepository.findExpiredLeasesForUpdate(now, batchSize);
        int reclaimed = 0;
        for (JobExecution exec : expired) {
            if (exec.getLockedBy() == null || exec.getLeaseToken() == null) {
                continue;
            }
            boolean transitioned = applyFencedFailureTransition(
                    exec,
                    exec.getLockedBy(),
                    exec.getLeaseToken(),
                    exec.getAttemptCount(),
                    "Worker lease expired (previous owner: " + exec.getLockedBy() + ")"
            );
            if (transitioned) {
                reclaimed++;
            }
        }
        metrics.recordLeasesReclaimed(reclaimed);
        return reclaimed;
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

    private boolean applyFencedFailureTransition(
            JobExecution exec,
            String workerId,
            UUID leaseToken,
            int attemptCount,
            String errorMessage
    ) {
        Instant now = clock.instant();
        String truncated = truncate(errorMessage, 2000);
        JobDefinition job = jobRepository.findById(exec.getJobId()).orElse(null);

        boolean canRetry = attemptCount <= exec.getMaxRetries();
        if (canRetry) {
            long initialMs = job != null ? job.getInitialBackoffMs() : 1000L;
            double multiplier = job != null ? job.getBackoffMultiplier() : 2.0;
            long maxMs = job != null ? job.getMaxBackoffMs() : 60_000L;

            Duration delay = backoffPolicy.nextDelay(Math.max(1, attemptCount), initialMs, multiplier, maxMs);
            int updated = executionRepository.transitionToRetry(
                    exec.getId(), workerId, leaseToken, attemptCount, truncated, now.plus(delay), now);
            if (updated == 1) {
                metrics.recordRetried();
                return true;
            }
            return false;
        }

        int updated = executionRepository.transitionToDeadLetter(
                exec.getId(), workerId, leaseToken, attemptCount, truncated, now);
        if (updated == 1) {
            if (dlqRepository.findByExecutionId(exec.getId()).isEmpty()) {
                String jobName = job != null ? job.getName() : "unknown";
                DeadLetterJob dlq = new DeadLetterJob(
                        UUID.randomUUID(),
                        exec.getId(),
                        exec.getJobId(),
                        jobName,
                        exec.getPayloadJson(),
                        truncated,
                        attemptCount,
                        now
                );
                dlqRepository.save(dlq);
            }
            metrics.recordDeadLettered();
            return true;
        }
        return false;
    }

    private String truncate(String text, int maxLen) {
        if (text == null) {
            return "Unknown error";
        }
        return text.length() <= maxLen ? text : text.substring(0, maxLen);
    }

    public record ClaimedExecution(JobExecution execution, JobDefinition jobDefinition) {}
}
