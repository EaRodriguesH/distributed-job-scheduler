package com.earhickenbick.scheduler.application.handler;

import org.springframework.stereotype.Component;

@Component
public class NoopJobHandler implements JobHandler {

    @Override
    public String type() {
        return "NOOP";
    }

    @Override
    public String execute(JobExecutionContext context) {
        return "{\"status\":\"ok\",\"handler\":\"NOOP\",\"attempt\":" + context.attemptNumber() + "}";
    }
}
