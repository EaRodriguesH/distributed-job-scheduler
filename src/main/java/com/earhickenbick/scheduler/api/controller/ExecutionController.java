package com.earhickenbick.scheduler.api.controller;

import com.earhickenbick.scheduler.api.dto.ExecutionResponse;
import com.earhickenbick.scheduler.application.service.JobManagementService;
import com.earhickenbick.scheduler.domain.model.ExecutionStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.web.PageableDefault;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/executions")
public class ExecutionController {

    private final JobManagementService jobService;

    public ExecutionController(JobManagementService jobService) {
        this.jobService = jobService;
    }

    @GetMapping
    public Page<ExecutionResponse> list(
            @RequestParam(required = false) UUID jobId,
            @RequestParam(required = false) ExecutionStatus status,
            @PageableDefault(size = 20) Pageable pageable
    ) {
        return jobService.listExecutions(jobId, status, pageable).map(ExecutionResponse::from);
    }

    @GetMapping("/{id}")
    public ExecutionResponse get(@PathVariable UUID id) {
        return ExecutionResponse.from(jobService.getExecution(id));
    }

    @PostMapping("/{id}/cancel")
    public ExecutionResponse cancel(@PathVariable UUID id) {
        return ExecutionResponse.from(jobService.cancelExecution(id));
    }
}
