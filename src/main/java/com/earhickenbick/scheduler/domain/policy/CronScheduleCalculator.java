package com.earhickenbick.scheduler.domain.policy;

import com.earhickenbick.scheduler.domain.exception.InvalidJobConfigurationException;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Optional;

@Component
public class CronScheduleCalculator {

    public void validate(String cronExpression, String timezone) {
        resolveZone(timezone);
        if (cronExpression == null || cronExpression.isBlank()) {
            return;
        }
        parse(cronExpression);
    }

    public Optional<Instant> computeNextRun(String cronExpression, String timezone, Instant reference) {
        if (cronExpression == null || cronExpression.isBlank()) {
            return Optional.empty();
        }
        ZoneId zoneId = resolveZone(timezone);
        CronExpression parsed = parse(cronExpression);
        ZonedDateTime next = parsed.next(reference.atZone(zoneId));
        return Optional.ofNullable(next).map(ZonedDateTime::toInstant);
    }

    private CronExpression parse(String cronExpression) {
        try {
            return CronExpression.parse(cronExpression.trim());
        } catch (IllegalArgumentException ex) {
            throw new InvalidJobConfigurationException("Invalid Spring 6-field cron expression: " + cronExpression);
        }
    }

    private ZoneId resolveZone(String timezone) {
        String resolved = (timezone == null || timezone.isBlank()) ? "UTC" : timezone.trim();
        try {
            return ZoneId.of(resolved);
        } catch (Exception ex) {
            throw new InvalidJobConfigurationException("Invalid timezone: " + resolved);
        }
    }
}
