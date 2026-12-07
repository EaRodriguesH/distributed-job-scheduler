package com.earhickenbick.scheduler.application.service;

import com.earhickenbick.scheduler.domain.exception.ConflictException;
import com.earhickenbick.scheduler.domain.exception.ResourceNotFoundException;
import com.earhickenbick.scheduler.domain.model.DeadLetterJob;
import com.earhickenbick.scheduler.domain.model.JobDefinition;
import com.earhickenbick.scheduler.domain.model.JobExecution;
import com.earhickenbick.scheduler.infrastructure.persistence.DeadLetterJobRepository;
import com.earhickenbick.scheduler.infrastructure.persistence.JobDefinitionRepository;
import com.earhickenbick.scheduler.infrastructure.persistence.JobExecutionRepository;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.UUID;

@Service
public class DeadLetterService {

    private final DeadLetterJobRepository dlqRepository;
    private final JobDefinitionRepository jobRepository;
    private final JobExecutionRepository executionRepository;
    private final Clock clock;

    public DeadLetterService(
            DeadLetterJobRepository dlqRepository,
            JobDefinitionRepository jobRepository,
            JobExecutionRepository executionRepository,
            Clock clock
    ) {
        this.dlqRepository = dlqRepository;
        this.jobRepository = jobRepository;
        this.executionRepository = executionRepository;
        this.clock = clock;
    }

    @Transactional(readOnly = true)
    public Page<DeadLetterJob> listDeadLetters(Pageable pageable) {
        return dlqRepository.findAllByOrderByFailedAtDesc(pageable);
    }

    @Transactional
    public JobExecution requeue(UUID deadLetterId) {
        DeadLetterJob dlq = dlqRepository.findById(deadLetterId)
                .orElseThrow(() -> new ResourceNotFoundException("Dead-letter entry not found: " + deadLetterId));
        if (dlq.getRequeuedAt() != null) {
            throw new ConflictException("Dead-letter entry already requeued as execution " + dlq.getRequeuedExecutionId());
        }
        JobDefinition job = jobRepository.findById(dlq.getJobId())
                .orElseThrow(() -> new ResourceNotFoundException("Job definition no longer exists: " + dlq.getJobId()));

        Instant now = clock.instant();
        JobExecution newExecution = new JobExecution(
                UUID.randomUUID(),
                job.getId(),
                "dlq-requeue:" + dlq.getId(),
                job.getMaxRetries(),
                dlq.getPayloadJson(),
                now,
                now
        );
        JobExecution saved = executionRepository.save(newExecution);
        dlq.markRequeued(saved.getId(), now);
        dlqRepository.save(dlq);
        return saved;
    }
}
