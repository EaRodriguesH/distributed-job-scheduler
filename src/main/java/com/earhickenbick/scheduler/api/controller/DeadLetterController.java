package com.earhickenbick.scheduler.api.controller;

import com.earhickenbick.scheduler.api.dto.DeadLetterResponse;
import com.earhickenbick.scheduler.api.dto.ExecutionResponse;
import com.earhickenbick.scheduler.application.service.DeadLetterService;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.web.PageableDefault;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/dlq")
public class DeadLetterController {

    private final DeadLetterService dlqService;

    public DeadLetterController(DeadLetterService dlqService) {
        this.dlqService = dlqService;
    }

    @GetMapping
    public Page<DeadLetterResponse> list(@PageableDefault(size = 20) Pageable pageable) {
        return dlqService.listDeadLetters(pageable).map(DeadLetterResponse::from);
    }

    @PostMapping("/{id}/requeue")
    public ResponseEntity<ExecutionResponse> requeue(@PathVariable UUID id) {
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(ExecutionResponse.from(dlqService.requeue(id)));
    }
}
