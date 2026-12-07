package com.earhickenbick.scheduler.application.service;

import com.earhickenbick.scheduler.domain.model.JobDefinition;
import com.earhickenbick.scheduler.domain.model.JobExecution;
import com.earhickenbick.scheduler.domain.policy.CronScheduleCalculator;
import com.earhickenbick.scheduler.infrastructure.persistence.JobDefinitionRepository;
import com.earhickenbick.scheduler.infrastructure.persistence.JobExecutionRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class JobPlannerService {

    private final JobDefinitionRepository jobRepository;
    private final JobExecutionRepository executionRepository;
    private final CronScheduleCalculator cronCalculator;
    private final Clock clock;

    public JobPlannerService(
            JobDefinitionRepository jobRepository,
            JobExecutionRepository executionRepository,
            CronScheduleCalculator cronCalculator,
            Clock clock
    ) {
        this.jobRepository = jobRepository;
        this.executionRepository = executionRepository;
        this.cronCalculator = cronCalculator;
        this.clock = clock;
    }

    @Transactional
    public int planDueCronJobs(int batchSize) {
        Instant now = clock.instant();
        List<JobDefinition> dueJobs = jobRepository.findDueCronJobsForUpdate(now, batchSize);
        int planned = 0;

        for (JobDefinition job : dueJobs) {
            Instant slot = job.getNextRunAt();
            if (slot == null) {
                continue;
            }
            String deterministicKey = "cron:" + job.getId() + ":" + slot.getEpochSecond();
            if (executionRepository.findByIdempotencyKey(deterministicKey).isEmpty()) {
                JobExecution execution = new JobExecution(
                        UUID.randomUUID(),
                        job.getId(),
                        deterministicKey,
                        job.getMaxRetries(),
                        job.getPayloadJson(),
                        slot,
                        now
                );
                executionRepository.save(execution);
                planned++;
            }

            Instant reference = slot.isAfter(now) ? slot : now;
            Instant nextSlot = cronCalculator.computeNextRun(job.getCronExpression(), job.getTimezone(), reference)
                    .orElse(null);
            job.setNextRunAt(nextSlot);
            job.setUpdatedAt(now);
            jobRepository.save(job);
        }

        return planned;
    }
}
