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
import com.earhickenbick.scheduler.infrastructure.security.ApiKeyAuthInterceptor;
import com.fasterxml.jackson.databind.json.JsonMapper;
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

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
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
        "scheduler.worker.id=test-worker-1",
        "scheduler.security.api-key=test-secret-api-key"
})
class SchedulerIntegrationTest {

    private static final String API_KEY = "test-secret-api-key";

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
    void rejectsMutatingApiRequestsWithoutValidApiKey() throws Exception {
        mockMvc.perform(post("/api/v1/jobs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"unauth\",\"handlerType\":\"NOOP\"}"))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post("/api/v1/jobs")
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, "wrong-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"unauth\",\"handlerType\":\"NOOP\"}"))
                .andExpect(status().isUnauthorized());

        // Encoded and matrix-param path bypass attempts must also return 401
        mockMvc.perform(post(URI.create("/%61pi/v1/jobs"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"bypass1\",\"handlerType\":\"NOOP\"}"))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post(URI.create("/api;x=1/v1/jobs"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"bypass2\",\"handlerType\":\"NOOP\"}"))
                .andExpect(status().isUnauthorized());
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
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(createBody))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.name").value("daily-settlement"))
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andReturn().getResponse().getContentAsString();

        var mapper = JsonMapper.builder().build();
        String jobId = mapper.readTree(response).get("id").asText();

        mockMvc.perform(post("/api/v1/jobs/" + jobId + "/pause")
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PAUSED"));

        mockMvc.perform(post("/api/v1/jobs/" + jobId + "/resume")
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"));

        String firstTrigger = mockMvc.perform(post("/api/v1/jobs/" + jobId + "/trigger")
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
                        .header("Idempotency-Key", "manual-run-001")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isAccepted())
                .andReturn().getResponse().getContentAsString();

        String secondTrigger = mockMvc.perform(post("/api/v1/jobs/" + jobId + "/trigger")
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
                        .header("Idempotency-Key", "manual-run-001")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(mapper.readTree(firstTrigger).get("id").asText())
                .isEqualTo(mapper.readTree(secondTrigger).get("id").asText());
        assertThat(mapper.readTree(secondTrigger).get("idempotencyKey").asText())
                .isEqualTo("manual-run-001");
        assertThat(executionRepository.count()).isEqualTo(1);
    }

    @Test
    void idempotencyIsScopedPerJobAndSafeUnderConcurrency() throws Exception {
        JobDefinition jobA = createTestJob("job-alpha", "NOOP", "{}", 2, 100, 20);
        JobDefinition jobB = createTestJob("job-beta", "NOOP", "{}", 2, 100, 20);

        // Same key across two different jobs creates two distinct executions
        var execA = jobService.triggerJob(jobA.getId(), "shared-key-1", null, null);
        var execB = jobService.triggerJob(jobB.getId(), "shared-key-1", null, null);
        assertThat(execA.created()).isTrue();
        assertThat(execB.created()).isTrue();
        assertThat(execA.execution().getId()).isNotEqualTo(execB.execution().getId());

        // 20 concurrent triggers on the same job with the same key: 0 errors, 1 execution
        int concurrency = 20;
        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        CountDownLatch ready = new CountDownLatch(concurrency);
        CountDownLatch start = new CountDownLatch(1);
        List<Callable<JobManagementService.TriggerResult>> tasks = new ArrayList<>();
        for (int i = 0; i < concurrency; i++) {
            tasks.add(() -> {
                ready.countDown();
                start.await();
                return jobService.triggerJob(jobA.getId(), "concurrent-key-99", null, null);
            });
        }
        List<Future<JobManagementService.TriggerResult>> futures = tasks.stream().map(pool::submit).toList();
        ready.await();
        start.countDown();

        Set<UUID> ids = new HashSet<>();
        long createdCount = 0;
        for (Future<JobManagementService.TriggerResult> f : futures) {
            JobManagementService.TriggerResult res = f.get();
            ids.add(res.execution().getId());
            if (res.created()) {
                createdCount++;
            }
        }
        pool.shutdown();

        assertThat(ids).hasSize(1);
        assertThat(createdCount).isEqualTo(1);
    }

    @Test
    void validatesInputsAndRejectsReservedPrefixesAndInvalidSort() throws Exception {
        // Invalid JSON payload on create
        mockMvc.perform(post("/api/v1/jobs")
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"bad-json\",\"handlerType\":\"NOOP\",\"payloadJson\":\"{not-json\"}"))
                .andExpect(status().isBadRequest());

        JobDefinition job = createTestJob("valid-job", "NOOP", "{}", 2, 100, 20);

        // Oversized Idempotency-Key (>200 chars)
        String longKey = "k".repeat(250);
        mockMvc.perform(post("/api/v1/jobs/" + job.getId() + "/trigger")
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
                        .header("Idempotency-Key", longKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isBadRequest());

        // Reserved prefix cron:
        mockMvc.perform(post("/api/v1/jobs/" + job.getId() + "/trigger")
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
                        .header("Idempotency-Key", "cron:spoofed:123")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isBadRequest());

        // Invalid sort parameter -> 400
        mockMvc.perform(get("/api/v1/executions?sort=nonExistentField"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void fencingPreventsStaleAttemptAndCancellationFromBeingOverwritten() {
        JobDefinition job = createTestJob("fencing-job", "NOOP", "{}", 3, 50, 10);
        JobExecution exec = jobService.triggerJob(job.getId(), "fence-001", null, Instant.now().minusSeconds(1)).execution();

        // Attempt 1 claimed by worker-alpha
        JobExecution attempt1 = leaseService.claimBatch("worker-alpha", 5).getFirst().execution();
        UUID staleToken = attempt1.getLeaseToken();
        assertThat(leaseService.markRunning(exec.getId(), "worker-alpha", staleToken, 1)).isTrue();

        // Simulate lease expiration + reclaim + re-claim by the SAME worker (worker-alpha)
        JobExecution dbExec = executionRepository.findById(exec.getId()).orElseThrow();
        dbExec.setLeaseExpiresAt(Instant.now().minusSeconds(5));
        executionRepository.save(dbExec);
        assertThat(leaseService.reclaimExpiredLeases(10)).isEqualTo(1);

        JobExecution afterReclaim = executionRepository.findById(exec.getId()).orElseThrow();
        afterReclaim.setScheduledFor(Instant.now().minusSeconds(1));
        executionRepository.save(afterReclaim);

        JobExecution attempt2 = leaseService.claimBatch("worker-alpha", 5).getFirst().execution();
        assertThat(attempt2.getAttemptCount()).isEqualTo(2);
        assertThat(attempt2.getLeaseToken()).isNotEqualTo(staleToken);

        // Stale attempt 1 tries to renew and succeed -> MUST BE REJECTED
        assertThat(leaseService.renewHeartbeat(exec.getId(), "worker-alpha", staleToken, 1, 30)).isFalse();
        assertThat(leaseService.markSucceeded(exec.getId(), "worker-alpha", staleToken, 1, "{}", Duration.ofMillis(10))).isFalse();
        assertThat(executionRepository.findById(exec.getId()).orElseThrow().getStatus()).isEqualTo(ExecutionStatus.LEASED);

        // Cancel execution -> attempt 2 tries to markSucceeded -> MUST NOT OVERWRITE CANCELLED
        jobService.cancelExecution(exec.getId());
        assertThat(leaseService.markSucceeded(exec.getId(), "worker-alpha", attempt2.getLeaseToken(), 2, "{}", Duration.ofMillis(10))).isFalse();
        assertThat(executionRepository.findById(exec.getId()).orElseThrow().getStatus()).isEqualTo(ExecutionStatus.CANCELLED);
    }

    @Test
    void runnerAutoHeartbeatsLongRunningHandlerBeyondLeaseDuration() {
        JobDefinition job = createTestJob("long-job", "SIMULATED_WORK", "{\"durationMs\":2600}", 2, 100, 2);
        JobExecution exec = jobService.triggerJob(job.getId(), "long-001", null, Instant.now().minusSeconds(1)).execution();

        WorkerLeaseService.ClaimedExecution claimed = leaseService.claimBatch("test-worker-1", 5).getFirst();
        Instant initialExpiry = claimed.execution().getLeaseExpiresAt();

        workerRunner.executeClaimed(claimed);

        JobExecution finished = executionRepository.findById(exec.getId()).orElseThrow();
        assertThat(finished.getStatus()).isEqualTo(ExecutionStatus.SUCCEEDED);
        assertThat(finished.getHeartbeatAt()).isAfter(initialExpiry.minusSeconds(2));
    }

    @Test
    void concurrentWorkersClaimDistinctExecutionsWithoutDuplicates() throws Exception {
        JobDefinition job = createTestJob("concurrent-job", "NOOP", "{}", 2, 100, 20);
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
        JobDefinition job = createTestJob("transient-job", "FAIL_UNTIL_ATTEMPT", "{\"succeedOnAttempt\":2}", 3, 50, 20);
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
        JobDefinition job = createTestJob("always-fail-job", "ALWAYS_FAIL", "{}", 1, 50, 20);
        JobExecution exec = jobService.triggerJob(job.getId(), "dlq-001", null, Instant.now().minusSeconds(1)).execution();

        workerRunner.executeClaimed(leaseService.claimBatch("test-worker-1", 5).getFirst());
        JobExecution retrying = executionRepository.findById(exec.getId()).orElseThrow();
        assertThat(retrying.getStatus()).isEqualTo(ExecutionStatus.RETRY_SCHEDULED);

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

    private JobDefinition createTestJob(String name, String handlerType, String payload, int maxRetries, long initialBackoffMs, int leaseSeconds) {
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
                leaseSeconds
        ));
    }
}
