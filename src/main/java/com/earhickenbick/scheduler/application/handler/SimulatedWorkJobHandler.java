package com.earhickenbick.scheduler.application.handler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

@Component
public class SimulatedWorkJobHandler implements JobHandler {

    private final ObjectMapper objectMapper;

    public SimulatedWorkJobHandler(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public String type() {
        return "SIMULATED_WORK";
    }

    @Override
    public String execute(JobExecutionContext context) throws Exception {
        long durationMs = 150L;
        if (context.payloadJson() != null && !context.payloadJson().isBlank()) {
            JsonNode root = objectMapper.readTree(context.payloadJson());
            if (root.has("durationMs")) {
                durationMs = Math.max(10L, Math.min(30_000L, root.get("durationMs").asLong(150L)));
            }
        }
        long stepMs = Math.min(durationMs, 100L);
        long elapsed = 0L;
        while (elapsed < durationMs) {
            if (context.isLeaseLost()) {
                throw new InterruptedException("Lease lost during execution");
            }
            long sleep = Math.min(stepMs, durationMs - elapsed);
            Thread.sleep(sleep);
            elapsed += sleep;
        }
        return "{\"status\":\"completed\",\"durationMs\":" + durationMs + ",\"attempt\":" + context.attemptNumber() + "}";
    }
}
