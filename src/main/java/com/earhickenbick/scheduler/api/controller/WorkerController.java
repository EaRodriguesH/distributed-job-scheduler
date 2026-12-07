package com.earhickenbick.scheduler.api.controller;

import com.earhickenbick.scheduler.api.dto.WorkerNodeResponse;
import com.earhickenbick.scheduler.application.service.WorkerLeaseService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/v1/workers")
public class WorkerController {

    private final WorkerLeaseService leaseService;

    public WorkerController(WorkerLeaseService leaseService) {
        this.leaseService = leaseService;
    }

    @GetMapping
    public List<WorkerNodeResponse> list() {
        return leaseService.listWorkers().stream().map(WorkerNodeResponse::from).toList();
    }
}
