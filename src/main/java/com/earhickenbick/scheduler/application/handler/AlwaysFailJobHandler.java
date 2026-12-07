package com.earhickenbick.scheduler.application.handler;

import org.springframework.stereotype.Component;

@Component
public class AlwaysFailJobHandler implements JobHandler {

    @Override
    public String type() {
        return "ALWAYS_FAIL";
    }

    @Override
    public String execute(JobExecutionContext context) {
        throw new IllegalStateException("Simulated permanent failure on attempt " + context.attemptNumber());
    }
}
