package com.earhickenbick.scheduler.domain.model;

public enum ExecutionStatus {
    PENDING,
    LEASED,
    RUNNING,
    SUCCEEDED,
    RETRY_SCHEDULED,
    DEAD_LETTERED,
    CANCELLED
}
