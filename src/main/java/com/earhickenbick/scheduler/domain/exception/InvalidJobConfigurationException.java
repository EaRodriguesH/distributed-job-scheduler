package com.earhickenbick.scheduler.domain.exception;

public class InvalidJobConfigurationException extends RuntimeException {
    public InvalidJobConfigurationException(String message) {
        super(message);
    }
}
