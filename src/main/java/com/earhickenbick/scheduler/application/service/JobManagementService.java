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
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class JobManagementService {

    private static final int MAX_PAYLOAD_BYTES = 65_536;
    private static final int MAX_IDEMPOTENCY_KEY_LENGTH = 200;

    private final JobDefinitionRepository jobRepository;
    private final JobExecutionRepository executionRepository;
    private final JobHandlerRegistry handlerRegistry;
    private final CronScheduleCalculator cronCalculator;
    private final ObjectMapper objectMapper;
    private final Clock clock;

    public JobManagementService(
            JobDefinitionRepository jobRepository,
            JobExecutionRepository executionRepository,
            JobHandlerRegistry handlerRegistry,
            CronScheduleCalculator cronCalculator,
            ObjectMapper objectMapper,
            Clock clock
    ) {
        this.jobRepository = jobRepository;
        this.executionRepository = executionRepository;
        this.handlerRegistry = handlerRegistry;
        this.cronCalculator = cronCalculator;
        this.objectMapper = objectMapper;
        this.clock = clock;
    }

    @Transactional
    public JobDefinition createJob(CreateJobCommand cmd) {
        if (jobRepository.existsByName(cmd.name().trim())) {
            throw new ConflictException("Job with name '" + cmd.name() + "' already exists");
        }
        handlerRegistry.getRequired(cmd.handlerType());
        validateBackoff(cmd.maxRetries(), cmd.initialBackoffMs(), cmd.backoffMultiplier(), cmd.maxBackoffMs(), cmd.leaseDurationSeconds());
        String validatedPayload = validateJsonPayload(cmd.payloadJson(), true);
        String tz = (cmd.timezone() == null || cmd.timezone().isBlank()) ? "UTC" : cmd.timezone().trim();
        cronCalculator.validate(cmd.cronExpression(), tz);

        Instant now = clock.instant();
        Instant nextRunAt = cronCalculator.computeNextRun(cmd.cronExpression(), tz, now).orElse(null);

        JobDefinition job = new JobDefinition(
                UUID.randomUUID(),
                cmd.name().trim(),
                cmd.description(),
                cmd.handlerType().trim().toUpperCase(),
                validatedPayload,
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
        String normalizedKey = validateExternalIdempotencyKey(idempotencyKey);
        String payload = (overridePayloadJson != null && !overridePayloadJson.isBlank())
                ? validateJsonPayload(overridePayloadJson, false)
                : job.getPayloadJson();

        Instant now = clock.instant();
        Instant runAt = scheduledFor != null ? scheduledFor : now;
        UUID newId = UUID.randomUUID();

        if (normalizedKey != null) {
            int inserted = executionRepository.insertIdempotent(
                    newId, job.getId(), normalizedKey, job.getMaxRetries(), payload, runAt, now);
            if (inserted == 1) {
                JobExecution created = executionRepository.findById(newId).orElseThrow();
                return new TriggerResult(created, true);
            }
            JobExecution existing = executionRepository.findByJobIdAndIdempotencyKey(job.getId(), normalizedKey)
                    .orElseThrow(() -> new ConflictException("Idempotency conflict for key: " + normalizedKey));
            return new TriggerResult(existing, false);
        }

        JobExecution execution = new JobExecution(
                newId,
                job.getId(),
                null,
                job.getMaxRetries(),
                payload,
                runAt,
                now
        );
        return new TriggerResult(executionRepository.saveAndFlush(execution), true);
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
        if (!executionRepository.existsById(executionId)) {
            throw new ResourceNotFoundException("Execution not found: " + executionId);
        }
        int updated = executionRepository.cancelIfActive(executionId, clock.instant());
        if (updated == 0) {
            JobExecution current = getExecution(executionId);
            throw new ConflictException("Execution in terminal status cannot be cancelled: " + current.getStatus());
        }
        return getExecution(executionId);
    }

    private void validateBackoff(int maxRetries, long initialMs, double multiplier, long maxMs, int leaseSec) {
        if (maxRetries < 0 || maxRetries > 50) {
            throw new InvalidJobConfigurationException("maxRetries must be between 0 and 50");
        }
        if (initialMs <= 0 || maxMs < initialMs) {
            throw new InvalidJobConfigurationException("initialBackoffMs must be > 0 and <= maxBackoffMs");
        }
        if (!Double.isFinite(multiplier) || multiplier < 1.0 || multiplier > 100.0) {
            throw new InvalidJobConfigurationException("backoffMultiplier must be a finite number between 1.0 and 100.0");
        }
        if (leaseSec < 2 || leaseSec > 3600) {
            throw new InvalidJobConfigurationException("leaseDurationSeconds must be between 2 and 3600");
        }
    }

    private String validateJsonPayload(String raw, boolean defaultEmpty) {
        if (raw == null || raw.isBlank()) {
            return defaultEmpty ? "{}" : null;
        }
        if (raw.length() > MAX_PAYLOAD_BYTES) {
            throw new InvalidJobConfigurationException("payloadJson exceeds maximum size of " + MAX_PAYLOAD_BYTES + " characters");
        }
        try {
            objectMapper.readTree(raw);
            return raw;
        } catch (Exception ex) {
            throw new InvalidJobConfigurationException("payloadJson must be valid JSON");
        }
    }

    private String validateExternalIdempotencyKey(String raw) {
        String key = normalizeBlank(raw);
        if (key == null) {
            return null;
        }
        if (key.length() > MAX_IDEMPOTENCY_KEY_LENGTH) {
            throw new InvalidJobConfigurationException(
                    "Idempotency-Key exceeds maximum length of " + MAX_IDEMPOTENCY_KEY_LENGTH + " characters");
        }
        String lower = key.toLowerCase();
        if (lower.startsWith("cron:") || lower.startsWith("dlq-requeue:")) {
            throw new InvalidJobConfigurationException("Idempotency-Key prefix is reserved for internal scheduler use");
        }
        return key;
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
