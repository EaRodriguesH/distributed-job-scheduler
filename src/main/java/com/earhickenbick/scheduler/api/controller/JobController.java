package com.earhickenbick.scheduler.api.controller;

import com.earhickenbick.scheduler.api.dto.CreateJobRequest;
import com.earhickenbick.scheduler.api.dto.ExecutionResponse;
import com.earhickenbick.scheduler.api.dto.JobResponse;
import com.earhickenbick.scheduler.api.dto.TriggerJobRequest;
import com.earhickenbick.scheduler.application.service.JobManagementService;
import com.earhickenbick.scheduler.domain.model.JobDefinition;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/jobs")
public class JobController {

    private final JobManagementService jobService;

    public JobController(JobManagementService jobService) {
        this.jobService = jobService;
    }

    @PostMapping
    public ResponseEntity<JobResponse> create(@Valid @RequestBody CreateJobRequest req) {
        JobDefinition created = jobService.createJob(new JobManagementService.CreateJobCommand(
                req.name(),
                req.description(),
                req.handlerType(),
                req.payloadJson() != null ? req.payloadJson() : "{}",
                req.cronExpression(),
                req.timezone() != null ? req.timezone() : "UTC",
                req.maxRetries() != null ? req.maxRetries() : 3,
                req.initialBackoffMs() != null ? req.initialBackoffMs() : 1000L,
                req.backoffMultiplier() != null ? req.backoffMultiplier() : 2.0,
                req.maxBackoffMs() != null ? req.maxBackoffMs() : 60_000L,
                req.leaseDurationSeconds() != null ? req.leaseDurationSeconds() : 30
        ));
        return ResponseEntity.status(HttpStatus.CREATED).body(JobResponse.from(created));
    }

    @GetMapping
    public List<JobResponse> list() {
        return jobService.listJobs().stream().map(JobResponse::from).toList();
    }

    @GetMapping("/{id}")
    public JobResponse get(@PathVariable UUID id) {
        return JobResponse.from(jobService.getJob(id));
    }

    @PostMapping("/{id}/pause")
    public JobResponse pause(@PathVariable UUID id) {
        return JobResponse.from(jobService.pauseJob(id));
    }

    @PostMapping("/{id}/resume")
    public JobResponse resume(@PathVariable UUID id) {
        return JobResponse.from(jobService.resumeJob(id));
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> delete(@PathVariable UUID id) {
        jobService.deleteJob(id);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/{id}/trigger")
    public ResponseEntity<ExecutionResponse> trigger(
            @PathVariable UUID id,
            @RequestHeader(value = "Idempotency-Key", required = false) String headerKey,
            @RequestBody(required = false) TriggerJobRequest body
    ) {
        String key = (headerKey != null && !headerKey.isBlank())
                ? headerKey
                : (body != null ? body.idempotencyKey() : null);
        String payload = body != null ? body.payloadJson() : null;
        var scheduledFor = body != null ? body.scheduledFor() : null;

        JobManagementService.TriggerResult result = jobService.triggerJob(id, key, payload, scheduledFor);
        HttpStatus status = result.created() ? HttpStatus.ACCEPTED : HttpStatus.OK;
        return ResponseEntity.status(status).body(ExecutionResponse.from(result.execution()));
    }
}
