package com.earhickenbick.scheduler;

import com.earhickenbick.scheduler.application.service.DeadLetterService;
import com.earhickenbick.scheduler.application.service.JobManagementService;
import com.earhickenbick.scheduler.application.service.JobPlannerService;
import com.earhickenbick.scheduler.application.service.WorkerLeaseService;
import com.earhickenbick.scheduler.application.worker.DistributedWorkerRunner;
import com.earhickenbick.scheduler.domain.model.DeadLetterJob;
import com.earhickenbick.scheduler.domain.model.ExecutionStatus;
import com.earhickenbick.scheduler.domain.model.JobDefinition;
import com.earhickenbick.scheduler.domain.model.JobExecution;
import com.earhickenbick.scheduler.domain.model.JobStatus;
import com.earhickenbick.scheduler.infrastructure.persistence.DeadLetterJobRepository;
import com.earhickenbick.scheduler.infrastructure.persistence.JobDefinitionRepository;
import com.earhickenbick.scheduler.infrastructure.persistence.JobExecutionRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@AutoConfigureObservability
@Testcontainers
@TestPropertySource(properties = {
        "scheduler.worker.enabled=false",
        "scheduler.worker.id=test-worker-1"
})
class SchedulerIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private JobManagementService jobService;

    @Autowired
    private JobPlannerService plannerService;

    @Autowired
    private WorkerLeaseService leaseService;

    @Autowired
    private DeadLetterService dlqService;

    @Autowired
    private DistributedWorkerRunner workerRunner;

    @Autowired
    private JobDefinitionRepository jobRepository;

    @Autowired
    private JobExecutionRepository executionRepository;

    @Autowired
    private DeadLetterJobRepository dlqRepository;

    @BeforeEach
    void cleanDb() {
        dlqRepository.deleteAll();
        executionRepository.deleteAll();
        jobRepository.deleteAll();
    }

    @Test
    void apiCreatesPausesResumesAndTriggersJobIdempotently() throws Exception {
        String createBody = """
                {
                  "name": "daily-settlement",
                  "description": "Runs daily ledger settlement",
                  "handlerType": "NOOP",
                  "cronExpression": "0 0 3 * * *",
                  "timezone": "UTC",
                  "maxRetries": 2,
                  "initialBackoffMs": 500,
                  "backoffMultiplier": 2.0,
                  "maxBackoffMs": 5000,
                  "leaseDurationSeconds": 20
                }
                """;

        String response = mockMvc.perform(post("/api/v1/jobs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(createBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("daily-settlement"))
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andReturn().getResponse().getContentAsString();

        String jobId = com.fasterxml.jackson.databind.json.JsonMapper.builder().build()
                .readTree(response).get("id").asText();

        mockMvc.perform(post("/api/v1/jobs/" + jobId + "/pause"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PAUSED"));

        mockMvc.perform(post("/api/v1/jobs/" + jobId + "/resume"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"));

        String firstTrigger = mockMvc.perform(post("/api/v1/jobs/" + jobId + "/trigger")
                        .header("Idempotency-Key", "manual-run-001")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isAccepted())
                .andReturn().getResponse().getContentAsString();

        String secondTrigger = mockMvc.perform(post("/api/v1/jobs/" + jobId + "/trigger")
                        .header("Idempotency-Key", "manual-run-001")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        var mapper = com.fasterxml.jackson.databind.json.JsonMapper.builder().build();
        assertThat(mapper.readTree(firstTrigger).get("id").asText())
                .isEqualTo(mapper.readTree(secondTrigger).get("id").asText());
        assertThat(mapper.readTree(secondTrigger).get("idempotencyKey").asText())
                .isEqualTo("manual-run-001");
        assertThat(executionRepository.count()).isEqualTo(1);
    }

    @Test
    void concurrentWorkersClaimDistinctExecutionsWithoutDuplicates() throws Exception {
        JobDefinition job = createTestJob("concurrent-job", "NOOP", "{}", 2, 100);
        for (int i = 0; i < 12; i++) {
            jobService.triggerJob(job.getId(), "batch-key-" + i, null, Instant.now().minusSeconds(1));
        }

        ExecutorService pool = Executors.newFixedThreadPool(4);
        List<Callable<List<UUID>>> tasks = new ArrayList<>();
        for (int w = 1; w <= 4; w++) {
            String workerId = "worker-" + w;
            tasks.add(() -> leaseService.claimBatch(workerId, 5).stream()
                    .map(c -> c.execution().getId())
                    .toList());
        }

        List<Future<List<UUID>>> futures = pool.invokeAll(tasks);
        pool.shutdown();

        Set<UUID> allClaimed = new HashSet<>();
        int totalReturned = 0;
        for (Future<List<UUID>> f : futures) {
            List<UUID> ids = f.get();
            totalReturned += ids.size();
            allClaimed.addAll(ids);
        }

        assertThat(totalReturned).isEqualTo(12);
        assertThat(allClaimed).hasSize(12);
    }

    @Test
    void retriesWithBackoffAndRecoversOnSecondAttempt() {
        JobDefinition job = createTestJob("transient-job", "FAIL_UNTIL_ATTEMPT", "{\"succeedOnAttempt\":2}", 3, 50);
        JobExecution exec = jobService.triggerJob(job.getId(), "retry-001", null, Instant.now().minusSeconds(1)).execution();

        List<WorkerLeaseService.ClaimedExecution> firstClaim = leaseService.claimBatch("test-worker-1", 5);
        assertThat(firstClaim).hasSize(1);
        workerRunner.executeClaimed(firstClaim.getFirst());

        JobExecution afterFirst = executionRepository.findById(exec.getId()).orElseThrow();
        assertThat(afterFirst.getStatus()).isEqualTo(ExecutionStatus.RETRY_SCHEDULED);
        assertThat(afterFirst.getAttemptCount()).isEqualTo(1);
        assertThat(afterFirst.getLastError()).contains("transient failure");

        afterFirst.setScheduledFor(Instant.now().minusSeconds(1));
        executionRepository.save(afterFirst);

        List<WorkerLeaseService.ClaimedExecution> secondClaim = leaseService.claimBatch("test-worker-1", 5);
        assertThat(secondClaim).hasSize(1);
        workerRunner.executeClaimed(secondClaim.getFirst());

        JobExecution afterSecond = executionRepository.findById(exec.getId()).orElseThrow();
        assertThat(afterSecond.getStatus()).isEqualTo(ExecutionStatus.SUCCEEDED);
        assertThat(afterSecond.getAttemptCount()).isEqualTo(2);
        assertThat(afterSecond.getResultJson()).contains("recovered");
    }

    @Test
    void movesExhaustedExecutionToDeadLetterQueueAndSupportsRequeue() throws Exception {
        JobDefinition job = createTestJob("always-fail-job", "ALWAYS_FAIL", "{}", 1, 50);
        JobExecution exec = jobService.triggerJob(job.getId(), "dlq-001", null, Instant.now().minusSeconds(1)).execution();

        // Attempt 1 -> RETRY_SCHEDULED
        workerRunner.executeClaimed(leaseService.claimBatch("test-worker-1", 5).getFirst());
        JobExecution retrying = executionRepository.findById(exec.getId()).orElseThrow();
        assertThat(retrying.getStatus()).isEqualTo(ExecutionStatus.RETRY_SCHEDULED);

        // Attempt 2 (exceeds maxRetries=1) -> DEAD_LETTERED
        retrying.setScheduledFor(Instant.now().minusSeconds(1));
        executionRepository.save(retrying);
        workerRunner.executeClaimed(leaseService.claimBatch("test-worker-1", 5).getFirst());

        JobExecution dead = executionRepository.findById(exec.getId()).orElseThrow();
        assertThat(dead.getStatus()).isEqualTo(ExecutionStatus.DEAD_LETTERED);

        List<DeadLetterJob> dlqItems = dlqRepository.findAll();
        assertThat(dlqItems).hasSize(1);
        DeadLetterJob dlqItem = dlqItems.getFirst();

        mockMvc.perform(get("/api/v1/dlq"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content[0].jobName").value("always-fail-job"));

        JobExecution requeued = dlqService.requeue(dlqItem.getId());
        assertThat(requeued.getStatus()).isEqualTo(ExecutionStatus.PENDING);
        assertThat(dlqRepository.findById(dlqItem.getId()).orElseThrow().getRequeuedExecutionId())
                .isEqualTo(requeued.getId());
    }

    @Test
    void renewsHeartbeatAndReclaimsExpiredLease() {
        JobDefinition job = createTestJob("lease-job", "NOOP", "{}", 2, 100);
        JobExecution exec = jobService.triggerJob(job.getId(), "lease-001", null, Instant.now().minusSeconds(1)).execution();

        leaseService.claimBatch("worker-alpha", 5);
        Instant initialExpiry = executionRepository.findById(exec.getId()).orElseThrow().getLeaseExpiresAt();

        boolean renewed = leaseService.renewHeartbeat(exec.getId(), "worker-alpha", 120);
        assertThat(renewed).isTrue();
        Instant renewedExpiry = executionRepository.findById(exec.getId()).orElseThrow().getLeaseExpiresAt();
        assertThat(renewedExpiry).isAfter(initialExpiry);

        // Simulate crashed worker by backdating lease_expires_at
        JobExecution leased = executionRepository.findById(exec.getId()).orElseThrow();
        leased.setLeaseExpiresAt(Instant.now().minusSeconds(10));
        executionRepository.save(leased);

        int reclaimed = leaseService.reclaimExpiredLeases(10);
        assertThat(reclaimed).isEqualTo(1);

        JobExecution afterReclaim = executionRepository.findById(exec.getId()).orElseThrow();
        assertThat(afterReclaim.getStatus()).isEqualTo(ExecutionStatus.RETRY_SCHEDULED);
        assertThat(afterReclaim.getLockedBy()).isNull();
        assertThat(afterReclaim.getLastError()).contains("Worker lease expired");
    }

    @Test
    void plannerEnqueuesDueCronJobOnceAndAdvancesNextRun() {
        JobDefinition job = jobService.createJob(new JobManagementService.CreateJobCommand(
                "cron-metrics-job",
                "Periodic metrics rollup",
                "NOOP",
                "{}",
                "0 */5 * * * *",
                "UTC",
                2,
                500,
                2.0,
                5000,
                30
        ));
        job.setNextRunAt(Instant.now().minusSeconds(30));
        jobRepository.save(job);

        int firstPlan = plannerService.planDueCronJobs(10);
        int secondPlan = plannerService.planDueCronJobs(10);

        assertThat(firstPlan).isEqualTo(1);
        assertThat(secondPlan).isEqualTo(0);
        assertThat(executionRepository.count()).isEqualTo(1);
        JobDefinition updated = jobRepository.findById(job.getId()).orElseThrow();
        assertThat(updated.getStatus()).isEqualTo(JobStatus.ACTIVE);
        assertThat(updated.getNextRunAt()).isAfter(Instant.now());
    }

    @Test
    void exposesPrometheusMetricsEndpoint() throws Exception {
        mockMvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isOk())
                .andExpect(result -> assertThat(result.getResponse().getContentAsString())
                        .contains("scheduler_jobs_claimed_total"));
    }

    private JobDefinition createTestJob(String name, String handlerType, String payload, int maxRetries, long initialBackoffMs) {
        return jobService.createJob(new JobManagementService.CreateJobCommand(
                name,
                "Test job " + name,
                handlerType,
                payload,
                null,
                "UTC",
                maxRetries,
                initialBackoffMs,
                2.0,
                5000,
                20
        ));
    }
}
