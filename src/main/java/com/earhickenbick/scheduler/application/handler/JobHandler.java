package com.earhickenbick.scheduler.application.handler;

public interface JobHandler {

    String type();

    String execute(JobExecutionContext context) throws Exception;
}
