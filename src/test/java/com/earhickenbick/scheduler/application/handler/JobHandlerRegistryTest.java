package com.earhickenbick.scheduler.application.handler;

import com.earhickenbick.scheduler.domain.exception.InvalidJobConfigurationException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JobHandlerRegistryTest {

    @Test
    void resolvesHandlersCaseInsensitively() {
        JobHandlerRegistry registry = new JobHandlerRegistry(List.of(
                new NoopJobHandler(),
                new AlwaysFailJobHandler()
        ));

        assertThat(registry.getRequired("noop")).isInstanceOf(NoopJobHandler.class);
        assertThat(registry.supportedTypes()).containsExactlyInAnyOrder("NOOP", "ALWAYS_FAIL");
        assertThatThrownBy(() -> registry.getRequired("UNKNOWN"))
                .isInstanceOf(InvalidJobConfigurationException.class);
    }

    @Test
    void failUntilAttemptRecoversOnConfiguredAttempt() throws Exception {
        FailUntilAttemptJobHandler handler = new FailUntilAttemptJobHandler(new ObjectMapper());
        JobExecutionContext attempt1 = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), "retry-job", 1, "{\"succeedOnAttempt\":2}", () -> {});
        JobExecutionContext attempt2 = new JobExecutionContext(
                UUID.randomUUID(), UUID.randomUUID(), "retry-job", 2, "{\"succeedOnAttempt\":2}", () -> {});

        assertThatThrownBy(() -> handler.execute(attempt1)).isInstanceOf(IllegalStateException.class);
        assertThat(handler.execute(attempt2)).contains("\"recovered\"");
    }
}
