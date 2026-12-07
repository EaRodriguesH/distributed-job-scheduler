package com.earhickenbick.scheduler.application.handler;

import com.earhickenbick.scheduler.domain.exception.InvalidJobConfigurationException;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

@Component
public class JobHandlerRegistry {

    private final Map<String, JobHandler> handlers;

    public JobHandlerRegistry(List<JobHandler> handlerList) {
        this.handlers = handlerList.stream()
                .collect(Collectors.toUnmodifiableMap(
                        h -> h.type().toUpperCase(),
                        Function.identity()
                ));
    }

    public JobHandler getRequired(String handlerType) {
        if (handlerType == null || handlerType.isBlank()) {
            throw new InvalidJobConfigurationException("Handler type is required");
        }
        JobHandler handler = handlers.get(handlerType.trim().toUpperCase());
        if (handler == null) {
            throw new InvalidJobConfigurationException(
                    "Unsupported handlerType '" + handlerType + "'. Supported: " + handlers.keySet());
        }
        return handler;
    }

    public Set<String> supportedTypes() {
        return handlers.keySet();
    }
}
