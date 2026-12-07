package com.earhickenbick.scheduler.domain.policy;

import com.earhickenbick.scheduler.domain.exception.InvalidJobConfigurationException;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CronScheduleCalculatorTest {

    private final CronScheduleCalculator calculator = new CronScheduleCalculator();

    @Test
    void computesNextRunInUtc() {
        Instant ref = Instant.parse("2026-05-10T10:00:00Z");
        Optional<Instant> next = calculator.computeNextRun("0 */15 * * * *", "UTC", ref);
        assertThat(next).contains(Instant.parse("2026-05-10T10:15:00Z"));
    }

    @Test
    void computesNextRunInNamedTimezone() {
        Instant ref = Instant.parse("2026-05-10T11:30:00Z"); // 08:30 America/Sao_Paulo
        Optional<Instant> next = calculator.computeNextRun("0 0 9 * * *", "America/Sao_Paulo", ref);
        assertThat(next).contains(Instant.parse("2026-05-10T12:00:00Z")); // 09:00 BRT = 12:00 UTC
    }

    @Test
    void returnsEmptyForOneShotJobWithoutCron() {
        assertThat(calculator.computeNextRun(null, "UTC", Instant.now())).isEmpty();
        assertThat(calculator.computeNextRun("   ", "UTC", Instant.now())).isEmpty();
    }

    @Test
    void rejectsInvalidCronAndTimezone() {
        assertThatThrownBy(() -> calculator.validate("invalid cron", "UTC"))
                .isInstanceOf(InvalidJobConfigurationException.class);
        assertThatThrownBy(() -> calculator.validate("0 * * * * *", "Mars/Olympus"))
                .isInstanceOf(InvalidJobConfigurationException.class);
    }
}
