package com.earhickenbick.scheduler.application.handler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

@Component
public class FailUntilAttemptJobHandler implements JobHandler {

    private final ObjectMapper objectMapper;

    public FailUntilAttemptJobHandler(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public String type() {
        return "FAIL_UNTIL_ATTEMPT";
    }

    @Override
    public String execute(JobExecutionContext context) throws Exception {
        int succeedOnAttempt = 2;
        if (context.payloadJson() != null && !context.payloadJson().isBlank()) {
            JsonNode root = objectMapper.readTree(context.payloadJson());
            if (root.has("succeedOnAttempt")) {
                succeedOnAttempt = Math.max(1, root.get("succeedOnAttempt").asInt(2));
            }
        }
        if (context.attemptNumber() < succeedOnAttempt) {
            throw new IllegalStateException("Simulated transient failure on attempt " + context.attemptNumber());
        }
        return "{\"status\":\"recovered\",\"attempt\":" + context.attemptNumber() + "}";
    }
}
