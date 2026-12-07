package com.earhickenbick.scheduler.application.service;

import com.earhickenbick.scheduler.application.handler.JobHandlerRegistry;
import com.earhickenbick.scheduler.domain.exception.ConflictException;
import com.earhickenbick.scheduler.domain.exception.InvalidJobConfigurationException;
import com.earhickenbick.scheduler.domain.exception.ResourceNotFoundException;
import com.earhickenbick.scheduler.domain.model.ExecutionStatus;
import com.earhickenbick.scheduler.domain.model.JobDefinition;
import com.earhickenbick.scheduler.domain.model.JobExecution;
import com.earhickenbick.scheduler.domain.model.JobStatus;
import com.earhickenbick.scheduler.domain.policy.CronScheduleCalculator;
import com.earhickenbick.scheduler.infrastructure.persistence.JobDefinitionRepository;
import com.earhickenbick.scheduler.infrastructure.persistence.JobExecutionRepository;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
public class JobManagementService {

    private final JobDefinitionRepository jobRepository;
    private final JobExecutionRepository executionRepository;
    private final JobHandlerRegistry handlerRegistry;
    private final CronScheduleCalculator cronCalculator;
    private final Clock clock;

    public JobManagementService(
            JobDefinitionRepository jobRepository,
            JobExecutionRepository executionRepository,
            JobHandlerRegistry handlerRegistry,
            CronScheduleCalculator cronCalculator,
            Clock clock
    ) {
        this.jobRepository = jobRepository;
        this.executionRepository = executionRepository;
        this.handlerRegistry = handlerRegistry;
        this.cronCalculator = cronCalculator;
        this.clock = clock;
    }

    @Transactional
    public JobDefinition createJob(CreateJobCommand cmd) {
        if (jobRepository.existsByName(cmd.name().trim())) {
            throw new ConflictException("Job with name '" + cmd.name() + "' already exists");
        }
        handlerRegistry.getRequired(cmd.handlerType());
        validateBackoff(cmd.maxRetries(), cmd.initialBackoffMs(), cmd.backoffMultiplier(), cmd.maxBackoffMs(), cmd.leaseDurationSeconds());
        String tz = (cmd.timezone() == null || cmd.timezone().isBlank()) ? "UTC" : cmd.timezone().trim();
        cronCalculator.validate(cmd.cronExpression(), tz);

        Instant now = clock.instant();
        Instant nextRunAt = cronCalculator.computeNextRun(cmd.cronExpression(), tz, now).orElse(null);

        JobDefinition job = new JobDefinition(
                UUID.randomUUID(),
                cmd.name().trim(),
                cmd.description(),
                cmd.handlerType().trim().toUpperCase(),
                cmd.payloadJson(),
                normalizeBlank(cmd.cronExpression()),
                tz,
                cmd.maxRetries(),
                cmd.initialBackoffMs(),
                cmd.backoffMultiplier(),
                cmd.maxBackoffMs(),
                cmd.leaseDurationSeconds(),
                JobStatus.ACTIVE,
                nextRunAt,
                now
        );
        return jobRepository.save(job);
    }

    @Transactional(readOnly = true)
    public List<JobDefinition> listJobs() {
        return jobRepository.findAll();
    }

    @Transactional(readOnly = true)
    public JobDefinition getJob(UUID id) {
        return jobRepository.findById(id)
                .orElseThrow(() -> new ResourceNotFoundException("Job not found: " + id));
    }

    @Transactional
    public JobDefinition pauseJob(UUID id) {
        JobDefinition job = getJob(id);
        job.setStatus(JobStatus.PAUSED);
        job.setUpdatedAt(clock.instant());
        return jobRepository.save(job);
    }

    @Transactional
    public JobDefinition resumeJob(UUID id) {
        JobDefinition job = getJob(id);
        Instant now = clock.instant();
        job.setStatus(JobStatus.ACTIVE);
        if (job.getCronExpression() != null) {
            job.setNextRunAt(cronCalculator.computeNextRun(job.getCronExpression(), job.getTimezone(), now).orElse(null));
        }
        job.setUpdatedAt(now);
        return jobRepository.save(job);
    }

    @Transactional
    public void deleteJob(UUID id) {
        JobDefinition job = getJob(id);
        jobRepository.delete(job);
    }

    @Transactional
    public TriggerResult triggerJob(UUID jobId, String idempotencyKey, String overridePayloadJson, Instant scheduledFor) {
        JobDefinition job = getJob(jobId);
        String normalizedKey = normalizeBlank(idempotencyKey);

        if (normalizedKey != null) {
            Optional<JobExecution> existing = executionRepository.findByIdempotencyKey(normalizedKey);
            if (existing.isPresent()) {
                return new TriggerResult(existing.get(), false);
            }
        }

        Instant now = clock.instant();
        Instant runAt = scheduledFor != null ? scheduledFor : now;
        String payload = (overridePayloadJson != null && !overridePayloadJson.isBlank())
                ? overridePayloadJson
                : job.getPayloadJson();

        JobExecution execution = new JobExecution(
                UUID.randomUUID(),
                job.getId(),
                normalizedKey,
                job.getMaxRetries(),
                payload,
                runAt,
                now
        );

        try {
            JobExecution saved = executionRepository.saveAndFlush(execution);
            return new TriggerResult(saved, true);
        } catch (DataIntegrityViolationException ex) {
            if (normalizedKey != null) {
                return executionRepository.findByIdempotencyKey(normalizedKey)
                        .map(found -> new TriggerResult(found, false))
                        .orElseThrow(() -> ex);
            }
            throw ex;
        }
    }

    @Transactional(readOnly = true)
    public Page<JobExecution> listExecutions(UUID jobId, ExecutionStatus status, Pageable pageable) {
        if (jobId != null) {
            return executionRepository.findByJobIdOrderByCreatedAtDesc(jobId, pageable);
        }
        if (status != null) {
            return executionRepository.findByStatusOrderByCreatedAtDesc(status, pageable);
        }
        return executionRepository.findAll(pageable);
    }

    @Transactional(readOnly = true)
    public JobExecution getExecution(UUID executionId) {
        return executionRepository.findById(executionId)
                .orElseThrow(() -> new ResourceNotFoundException("Execution not found: " + executionId));
    }

    @Transactional
    public JobExecution cancelExecution(UUID executionId) {
        JobExecution execution = getExecution(executionId);
        if (execution.getStatus() == ExecutionStatus.SUCCEEDED
                || execution.getStatus() == ExecutionStatus.DEAD_LETTERED
                || execution.getStatus() == ExecutionStatus.CANCELLED) {
            throw new ConflictException("Execution in terminal status cannot be cancelled: " + execution.getStatus());
        }
        Instant now = clock.instant();
        execution.setStatus(ExecutionStatus.CANCELLED);
        execution.setFinishedAt(now);
        execution.setLockedBy(null);
        execution.setLeaseExpiresAt(null);
        execution.setUpdatedAt(now);
        return executionRepository.save(execution);
    }

    private void validateBackoff(int maxRetries, long initialMs, double multiplier, long maxMs, int leaseSec) {
        if (maxRetries < 0 || maxRetries > 50) {
            throw new InvalidJobConfigurationException("maxRetries must be between 0 and 50");
        }
        if (initialMs <= 0 || maxMs < initialMs) {
            throw new InvalidJobConfigurationException("initialBackoffMs must be > 0 and <= maxBackoffMs");
        }
        if (multiplier < 1.0) {
            throw new InvalidJobConfigurationException("backoffMultiplier must be >= 1.0");
        }
        if (leaseSec < 5 || leaseSec > 3600) {
            throw new InvalidJobConfigurationException("leaseDurationSeconds must be between 5 and 3600");
        }
    }

    private String normalizeBlank(String value) {
        return (value == null || value.isBlank()) ? null : value.trim();
    }

    public record CreateJobCommand(
            String name,
            String description,
            String handlerType,
            String payloadJson,
            String cronExpression,
            String timezone,
            int maxRetries,
            long initialBackoffMs,
            double backoffMultiplier,
            long maxBackoffMs,
            int leaseDurationSeconds
    ) {}

    public record TriggerResult(JobExecution execution, boolean created) {}
}
